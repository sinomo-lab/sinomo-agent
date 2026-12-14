//! A successor's prepared-change recovery past a body it cannot recover, on
//! the native test runtime: every node is a cluster-KV voter, so stopping
//! the shard's primary leaves a voter quorum that elects and commits.
//!
//! Each prepared body has its own requirements. A body recovery refuses
//! outright is reported and held back, and the bodies after it on the shard
//! still recover; later passes leave the held body until the shard's record
//! changes.

use super::commit_native_tests::{
    catch_up, directory, hold_replies, mode_change, primary, release, shard_root,
    switched_with_kv_voters,
};
use super::takeover_driver_native_tests::{keep_with_paths, lose};
use super::takeover_loss_native_tests::{record_from, wait_until};
use super::takeover_native_tests::{prepare_unknown, shard_id_of};
use super::*;
use crate::test_support::DfsTestRuntime;
use crate::{DfsPreparedOperationRecord, DfsPreparedOperationStatus};
use std::time::{Duration, Instant};

/// `operation`'s prepared record in `node`'s copy of the shard.
fn prepared_record(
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

/// Prepare a mode change of `current` at the primary that pins the journal
/// cut it is prepared at, as a source retirement pins its source family's
/// cut, and leave its outcome unknown: the members' acknowledgements are
/// held. A successor's journal runs past that cut, so its recovery of the
/// body at its own epoch refuses it.
fn prepare_pinned_unknown(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    current: &crate::DfsObjectMetadata,
    operation: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let cut = crate::LocalSobjMetadataBackend::open_for_inspection(
            shard_id_of(config),
            shard_root(runtime, &config.primary_node_id, config),
        )
        .unwrap()
        .journal_last_sequence();
        let mut payload = mode_change(config, current, 0o640, operation);
        payload.expected_journal_sequence = Some(cut);
        let mut service = primary(runtime);
        service
            .transport
            .set_operation_deadline(Some(Instant::now() + Duration::from_secs(2)));
        let outcome = service.publish_prepared_operation(payload);
        service.transport.set_operation_deadline(None);
        match outcome {
            Err(crate::DfsError::MetadataCommitOutcomeUnknown { .. }) => return,
            // Another commit landed between the read and the prepare.
            Err(crate::DfsError::Metadata { message })
                if message.contains("journal cut changed") && Instant::now() < deadline => {}
            Err(other) => panic!("{operation} stays prepared, not {other:?}"),
            Ok(_) => panic!("{operation} stays prepared, not committed"),
        }
    }
}

/// The primary stops with two prepared changes durable on both other members
/// and committed nowhere: R, which pins the journal cut it was prepared at,
/// and after it L. The member that takes over cannot recover R at its own
/// epoch, since its journal is past that cut. Its recovery reports R, holds
/// it back and recovers L; a later pass leaves R and changes nothing.
#[test]
fn native_recovery_goes_past_a_refused_prepare_and_holds_it() {
    let (mut runtime, config) = switched_with_kv_voters("native-recovery-hold", None);
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    let (refused, later) = {
        let mut service = primary(&runtime);
        (
            directory(&mut service, "/services/hold-refused"),
            directory(&mut service, "/services/hold-later"),
        )
    };
    for member in [&b, &c] {
        catch_up(&runtime, &config, member);
    }
    let gates = [&b, &c].map(|member| hold_replies(&runtime, &config, member));
    prepare_pinned_unknown(&runtime, &config, &refused, "hold-refused");
    prepare_unknown(&runtime, &config, &later, "hold-later");
    wait_until(
        "both members hold both prepares",
        &runtime,
        &[&b, &c],
        || {
            [&b, &c].into_iter().all(|member| {
                ["hold-refused", "hold-later"].into_iter().all(|operation| {
                    prepared_record(&runtime, member, &config, operation).is_some()
                })
            })
        },
    );
    let r = prepared_record(&runtime, &b, &config, "hold-refused").unwrap();
    let l = prepared_record(&runtime, &b, &config, "hold-later").unwrap();
    assert!(
        r.digest.prepare_sequence < l.digest.prepare_sequence,
        "R recovers first, in journal order"
    );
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
    let s = successor.primary_node_id.clone();
    assert_eq!(successor.epoch, config.epoch + 1);

    // L recovers although R, before it, does not.
    let l_recovery = crate::metadata_records::recovery_operation_id("hold-later", successor.epoch);
    wait_until(
        "the successor recovers the prepare after the refused one",
        &runtime,
        &[&b, &c],
        || {
            prepared_record(&runtime, &s, &config, &l_recovery).map(|record| record.status)
                == Some(DfsPreparedOperationStatus::Committed)
        },
    );
    assert_eq!(
        prepared_record(&runtime, &s, &config, "hold-later").map(|record| record.status),
        Some(DfsPreparedOperationStatus::Superseded)
    );
    // R stays prepared, and is held back once.
    let r_recovery =
        crate::metadata_records::recovery_operation_id("hold-refused", successor.epoch);
    assert_eq!(
        prepared_record(&runtime, &s, &config, "hold-refused").map(|record| record.status),
        Some(DfsPreparedOperationStatus::Prepared)
    );
    assert!(prepared_record(&runtime, &s, &config, &r_recovery).is_none());
    let held = || {
        crate::prepare_recovery_holds::held_for_test(&s)
            .into_iter()
            .find(|(operation, _)| operation == "hold-refused")
            .map(|(_, attempts)| attempts)
    };
    wait_until("the successor holds R back", &runtime, &[&b, &c], || {
        held().is_some()
    });
    let attempts = held().unwrap();

    // A later pass under the same record leaves R: it completes, tries
    // nothing, and the hold is unchanged.
    let mut service = crate::runtime_host::open_dfs_runtime_service_on_shard(
        runtime.data_dir(&s),
        Some(crate::test_runtime::executor().handle()),
        &successor,
    )
    .unwrap();
    assert_eq!(service.node_id, s);
    assert!(
        service
            .recover_durable_namespace_prepares_until_cancelled(&|| false)
            .unwrap(),
        "a held body does not keep the pass from completing"
    );
    drop(service);
    assert_eq!(held(), Some(attempts), "the later pass did not try R again");
    assert_eq!(
        prepared_record(&runtime, &s, &config, "hold-refused").map(|record| record.status),
        Some(DfsPreparedOperationStatus::Prepared)
    );
    runtime.close().unwrap();
}

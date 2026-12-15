//! The single-round replicated write commit on the native test runtime: a
//! prepared change that names its content holders before they answer, the
//! content carried with it, and the commit point every primary that commits
//! the change re-establishes. Each test is one case of the
//! `dfs-single-round-write-commit` model: its witnesses and its negative
//! controls.

use super::commit_native_tests::{
    catch_up, directory, durable_prefix, fail_journal_calls, hold_replies, members, primary,
    raise_n, release, shard_root, shrink, switched_with_kv_voters,
};
use super::takeover_driver_native_tests::{event_log, keep_with_paths, lose};
use super::takeover_loss_native_tests::{record_from, wait_until};
use super::takeover_native_tests::shard_id_of;
use super::*;
use crate::single_round::prepared_write_holders;
use crate::test_runtime::{FaultAction, FaultRule, Partition, RpcOrigin, executor};
use crate::test_support::DfsTestRuntime;
use crate::{DfsPreparedOperationRecord, DfsPreparedOperationStatus};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

/// The bound on every wait a test makes for an event.
const EVENT_BOUND: Duration = Duration::from_secs(90);

const STAGE_ROUTES: [&str; 2] = [
    crate::DFS_DATA_STAGE_BLOB_ROUTE,
    crate::DFS_DATA_STAGE_PATCH_ROUTE,
];

const JOURNAL_ROUTES: [&str; 2] = [
    crate::DFS_METADATA_JOURNAL_BATCH_ROUTE,
    crate::DFS_DATA_METADATA_JOURNAL_BATCH_ROUTE,
];

/// A three-member shard on the write-set protocol that accepts content W of
/// 2, with `/services/single` on every member.
fn shard(name: &str) -> (DfsTestRuntime, DfsMetadataShardConfig) {
    let (runtime, config) = switched_with_kv_voters(name, Some((2, 3)));
    raise_n(&runtime, &config, 2);
    {
        let mut service = primary(&runtime);
        directory(&mut service, "/services/single");
    }
    for member in &config.replica_node_ids {
        catch_up(&runtime, &config, member);
    }
    (runtime, config)
}

/// W of 2 on exactly `holders`, waiting for the commit.
fn options(holders: &[&NodeId]) -> crate::DfsWriteOptions {
    let holders = holders
        .iter()
        .map(|holder| (*holder).clone())
        .collect::<Vec<_>>();
    let mut policy = crate::DfsReplicationPolicy::new(2, 2).unwrap();
    policy.required_node_ids = holders.clone();
    crate::DfsWriteOptions {
        policy,
        replica_candidates: holders,
        wait_for_commit: true,
        foreground_replica_repair: false,
    }
}

/// One write through `node`'s client, the path a mounted writer takes.
fn write(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    path: &str,
    bytes: &[u8],
    options: crate::DfsWriteOptions,
    operation: &str,
) -> Result<crate::DfsStat, crate::DfsPosixError> {
    runtime
        .client(node)
        .unwrap()
        .posix_write_file_with_operation_id(path, bytes, options, operation)
}

/// One write on the primary's own shard service, which returns what the
/// publication boundary answered instead of following the record.
fn write_at_authority(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    path: &str,
    bytes: &[u8],
    options: crate::DfsWriteOptions,
    operation: &str,
) -> Result<crate::DfsStat, crate::DfsPosixError> {
    crate::runtime_host::with_daemon_dfs_exact_shard_service(
        runtime.data_dir(&config.primary_node_id),
        &runtime.runtime_handle(),
        config,
        operation,
        |service| service.posix_write_file_with_operation_id(path, bytes, options, operation),
    )
    .map_err(crate::DfsPosixError::Dfs)?
}

/// One write from `node`'s client on its own thread, bounded by `budget`.
fn write_from(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    path: &'static str,
    bytes: &'static [u8],
    options: crate::DfsWriteOptions,
    operation: &'static str,
    budget: Duration,
) -> mpsc::Receiver<Result<crate::DfsStat, crate::DfsPosixError>> {
    let data_dir = runtime.data_dir(node).clone();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let mut client =
            crate::runtime_host::open_dfs_runtime_service(&data_dir, Some(executor().handle()))
                .expect("the requester opens its client");
        client.set_transport_operation_deadline(Some(Instant::now() + budget));
        let _ = sender.send(client.posix_write_file_with_operation_id(
            path, bytes, options, operation,
        ));
    });
    receiver
}

/// The prepared changes `node`'s copy holds for the write `operation`.
fn changes(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    config: &DfsMetadataShardConfig,
    operation: &str,
) -> Vec<DfsPreparedOperationRecord> {
    crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(config),
        shard_root(runtime, node, config),
    )
    .and_then(|backend| backend.recorded_prepared_operations())
    .unwrap_or_default()
    .into_iter()
    .filter(|record| {
        record
            .terminal_intent
            .as_ref()
            .is_some_and(|intent| intent.operation_id.as_deref() == Some(operation))
    })
    .collect()
}

/// The one prepared change `node` holds for `operation`.
fn change(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    config: &DfsMetadataShardConfig,
    operation: &str,
) -> DfsPreparedOperationRecord {
    let mut found = changes(runtime, node, config, operation);
    assert_eq!(found.len(), 1, "{node} holds one change for {operation}");
    found.remove(0)
}

/// Whether `node`'s content store durably holds the content `record` names.
fn holds_content(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    record: &DfsPreparedOperationRecord,
) -> bool {
    let write = prepared_write_holders(&record.payload).expect("a content write");
    let store = crate::LocalContentStore::open_for_inspection(
        runtime.data_dir(node).root().join("dfs/content"),
    );
    crate::service_content::held_content_size(
        &store,
        &write.object_id,
        &write.version,
        &write.content_hash,
    )
    .is_some()
}

/// The calls `from` started to `to` on one of `routes` in the current
/// observation window.
fn calls(runtime: &DfsTestRuntime, from: &NodeId, to: &NodeId, routes: &[&str]) -> usize {
    runtime
        .rpc_observations()
        .iter()
        .filter(|call| {
            call.source == *from && call.target == *to && routes.contains(&call.route.as_str())
        })
        .map(|call| call.call_id)
        .collect::<BTreeSet<_>>()
        .len()
}

/// `path` read through `reader`'s client: its stat and bytes.
fn read(runtime: &DfsTestRuntime, reader: &NodeId, path: &str) -> (crate::DfsStat, Vec<u8>) {
    let mut client = runtime.client(reader).unwrap();
    let started = Instant::now();
    loop {
        match (
            client.posix_stat_distributed(path),
            client.posix_read_file_distributed(path),
        ) {
            (Ok(stat), Ok(bytes)) => return (stat, bytes),
            (stat, bytes) => assert!(
                started.elapsed() < EVENT_BOUND,
                "{path} is readable: {stat:?} {bytes:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The named holders of `record` and those it named before they confirmed.
fn named(record: &DfsPreparedOperationRecord) -> (BTreeSet<NodeId>, BTreeSet<NodeId>) {
    let write = prepared_write_holders(&record.payload).expect("a content write");
    (write.holders.into_iter().collect(), write.planned)
}

fn unknown_missing(
    outcome: &Result<crate::DfsStat, crate::DfsPosixError>,
) -> Option<(usize, usize, Vec<NodeId>)> {
    match outcome {
        Err(crate::DfsPosixError::Dfs(crate::DfsError::MetadataCommitOutcomeUnknown {
            cause:
                crate::DfsCommitOutcomeUnknownCause::AcknowledgementsMissing {
                    required,
                    acknowledged,
                    missing,
                },
            ..
        })) => Some((*required, *acknowledged, missing.clone())),
        _ => None,
    }
}

/// Model witness `MemberHolderCommitsInOneExchange`: the second holder is a
/// write-set member. It receives the content and the frames in one message,
/// no content transfer precedes the prepared change, and its acknowledgement
/// is its content confirmation.
#[test]
fn native_single_round_carries_content_with_the_change_to_a_member_holder() {
    let (runtime, config) = shard("native-single-round-member");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    runtime.checkpoint_rpc_observation_window().unwrap();
    let path = "/services/single/member.bin";
    let operation = "single-round-member";
    let stat = write(
        &runtime,
        &p,
        path,
        b"one exchange to a member holder",
        options(&[&p, &b]),
        operation,
    )
    .expect("the write commits in one exchange");
    for member in [&b, &c] {
        assert_eq!(
            calls(&runtime, &p, member, &STAGE_ROUTES),
            0,
            "no content transfer to {member} precedes the prepared change"
        );
        assert!(
            calls(&runtime, &p, member, &JOURNAL_ROUTES) >= 1,
            "{member} is sent the prepared change"
        );
    }
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let (holders, planned) = named(&record);
    assert_eq!(holders, [p.clone(), b.clone()].into_iter().collect());
    assert_eq!(
        planned,
        [b.clone()].into_iter().collect(),
        "the change named B before B had answered"
    );
    assert!(holds_content(&runtime, &p, &record));
    assert!(
        holds_content(&runtime, &b, &record),
        "the member holder stored the content it acknowledged"
    );
    assert!(
        !holds_content(&runtime, &c, &record),
        "a member the change does not name receives frames only"
    );
    let (read_stat, bytes) = read(&runtime, &c, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(bytes, b"one exchange to a member holder");
    runtime.close().unwrap();
}

/// Model witness `OutsideHolderCommitsInOneExchange`: the second holder is
/// outside the write set. It is sent the content alone, in parallel with the
/// frames the members get, and the commit waits for its confirmation.
#[test]
fn native_single_round_sends_content_alone_to_a_holder_outside_the_write_set() {
    let (runtime, config) = shard("native-single-round-outside");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    shrink(&runtime, &config, &c, 2);
    runtime.checkpoint_rpc_observation_window().unwrap();
    let path = "/services/single/outside.bin";
    let operation = "single-round-outside";
    let stat = write(
        &runtime,
        &p,
        path,
        b"one exchange to an outside holder",
        options(&[&p, &c]),
        operation,
    )
    .expect("the write commits in one exchange");
    assert_eq!(
        calls(&runtime, &p, &c, &STAGE_ROUTES),
        1,
        "the outside holder is sent the content once"
    );
    assert_eq!(
        calls(&runtime, &p, &b, &STAGE_ROUTES),
        0,
        "a member that is not a holder is sent no content"
    );
    assert!(calls(&runtime, &p, &b, &JOURNAL_ROUTES) >= 1);
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let (holders, planned) = named(&record);
    assert_eq!(holders, [p.clone(), c.clone()].into_iter().collect());
    assert_eq!(planned, [c.clone()].into_iter().collect());
    assert!(holds_content(&runtime, &c, &record));
    assert!(!holds_content(&runtime, &b, &record));
    let (read_stat, bytes) = read(&runtime, &b, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(bytes, b"one exchange to an outside holder");
    runtime.close().unwrap();
}

/// One authority probe of `record` from the primary to `member`: the
/// primary's frames past the member's head when `frames`, and the write's
/// content when `carried`. The primary must be running. Returns the command
/// and the confirmation its acknowledgement carries.
fn probe_command(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    member: &NodeId,
    record: &DfsPreparedOperationRecord,
    label: &str,
    frames: bool,
    carried: Option<&[u8]>,
) -> (crate::DfsMetadataJournalBatchCommand, Option<String>) {
    let p = &config.primary_node_id;
    let shard_id = shard_id_of(config);
    let current = record_from(runtime, config, p).shard;
    let write = prepared_write_holders(&record.payload).expect("a content write");
    let service = primary(runtime);
    let backend = service.metadata_backend().unwrap();
    let prefix = backend.metadata_prefix_proof(&shard_id).unwrap().unwrap();
    let held =
        durable_prefix(runtime, member, config).map_or(0, |prefix| prefix.journal_sequence);
    let journal_frames = if frames && held < prefix.journal_sequence {
        let batch = backend
            .journal_batch_for_shard_since_limited(&shard_id, held, 64, usize::MAX)
            .unwrap()
            .expect("the primary's journal past the member's head");
        assert_eq!(batch.next_after_sequence, prefix.journal_sequence);
        backend.journal_frames_for_batch(&batch).unwrap()
    } else {
        Vec::new()
    };
    let probe = crate::DfsMetadataAuthorityProbe {
        probe_id: label.into(),
        expected_shard: current.clone(),
        operation: crate::DfsMetadataAuthorityOperation::PreparedOperation {
            operation_id: record.digest.operation_id.clone(),
            file_system_id: record.digest.file_system_id.clone(),
            shard_id: record.digest.shard_id.clone(),
            owner_epoch: record.digest.owner_epoch,
            prepare_sequence: record.digest.prepare_sequence,
            payload_digest: record.digest.payload_digest.clone(),
        },
        prepared_prefix: prefix.clone(),
        holder_content: carried.map(|bytes| crate::DfsPreparedHolderContent {
            object_id: write.object_id.clone(),
            version: write.version.clone(),
            content_hash: write.content_hash.clone(),
            bytes: bytes::Bytes::copy_from_slice(bytes),
        }),
        holder_statement: false,
    };
    let command = crate::DfsMetadataJournalBatchCommand {
        request_id: label.into(),
        source_node_id: Some(p.clone()),
        file_system_id: Some(config.file_system_id.clone()),
        authority_epoch: Some(current.epoch),
        verify_prefix_only: false,
        prefix_probe: None,
        authority_probe: Some(probe.clone()),
        durable_replication: None,
        batch: crate::DfsMetadataJournalFrameBatch {
            shard_id,
            next_after_sequence: prefix.journal_sequence,
            journal_frames,
        },
    };
    (
        command,
        crate::service_replica::metadata_authority_probe_confirmation_id(&probe),
    )
}

/// `member`'s answer to `command` through its daemon, as the primary's
/// authority round reaches it.
fn ask_member(
    runtime: &DfsTestRuntime,
    p: &NodeId,
    member: &NodeId,
    command: &crate::DfsMetadataJournalBatchCommand,
) -> crate::DfsMetadataJournalBatchResponse {
    crate::decode_dfs_metadata_journal_batch_rpc_response(
        &runtime
            .rpc_request(
                p,
                member,
                crate::dfs_metadata_journal_batch_rpc_request(command).unwrap(),
                Duration::from_secs(30),
            )
            .unwrap(),
    )
    .unwrap()
}

/// Negative control `AcknowledgeWithoutContent`, at the member: a member a
/// prepared change names a holder persists the frames but withholds its
/// acknowledgement while it lacks the content, acknowledges once the content
/// arrives with the change, and keeps answering for itself on a repeated
/// acknowledgement. A member the change does not name acknowledges from the
/// frames alone.
#[test]
fn native_named_member_refuses_without_content_and_acknowledges_once_it_is_sent() {
    let (runtime, config) = shard("native-single-round-refusal");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // The change and its content never reach B: the write stays prepared.
    fail_journal_calls(&runtime, &config, &b);
    let operation = "single-round-refusal";
    let bytes = b"content the named member does not hold yet";
    let outcome = write_at_authority(
        &runtime,
        &config,
        "/services/single/refusal.bin",
        bytes,
        options(&[&p, &b]),
        operation,
    );
    assert!(
        unknown_missing(&outcome).is_some_and(|(_, _, missing)| missing == vec![b.clone()]),
        "a change its named member has not acknowledged stays prepared: {outcome:?}"
    );
    runtime.clear_faults();
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    assert!(!holds_content(&runtime, &b, &record));
    let ask = |member: &NodeId, label: &str, frames: bool, carried: bool| {
        let (command, confirmation) = probe_command(
            &runtime,
            &config,
            member,
            &record,
            label,
            frames,
            carried.then_some(bytes.as_slice()),
        );
        (ask_member(&runtime, &p, member, &command), confirmation)
    };
    let (refused, _) = ask(&b, "single-round-refusal-frames", true, false);
    assert_eq!(
        refused.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "a named holder without the content acknowledges nothing: {refused:?}"
    );
    assert_eq!(refused.verified_authority_probe_id, None);
    // The frames are durable on the member all the same: an empty
    // confirmation finds the change there and is refused for the content.
    let (refused_again, _) = ask(&b, "single-round-refusal-confirmation", false, false);
    assert_eq!(
        refused_again.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "a repeated acknowledgement is refused the same way: {refused_again:?}"
    );
    let (acknowledged, confirmation) = ask(&b, "single-round-refusal-content", false, true);
    assert_eq!(
        acknowledged.result,
        crate::DfsMetadataJournalBatchResult::Applied,
        "the content arrives with the change: {acknowledged:?}"
    );
    assert!(confirmation.is_some());
    assert_eq!(acknowledged.verified_authority_probe_id, confirmation);
    assert!(holds_content(&runtime, &b, &record));
    let (repeated, confirmation) = ask(&b, "single-round-refusal-repeat", false, false);
    assert_eq!(repeated.result, crate::DfsMetadataJournalBatchResult::Applied);
    assert_eq!(repeated.verified_authority_probe_id, confirmation);
    let (unnamed, confirmation) = ask(&c, "single-round-refusal-unnamed", false, false);
    assert_eq!(
        unnamed.result,
        crate::DfsMetadataJournalBatchResult::Applied,
        "a member the change does not name acknowledges the frames: {unnamed:?}"
    );
    assert_eq!(unnamed.verified_authority_probe_id, confirmation);
    assert!(!holds_content(&runtime, &c, &record));
    // The same operation id now commits the same change.
    write(
        &runtime,
        &p,
        "/services/single/refusal.bin",
        bytes,
        options(&[&p, &b]),
        operation,
    )
    .expect("the retry commits the prepared change");
    assert_eq!(
        change(&runtime, &p, &config, operation).digest,
        record.digest
    );
    runtime.close().unwrap();
}

/// A recovering primary sends the prepared change again without the content,
/// as recovery always has. The member the change names answers that it lacks
/// the content, the primary sends it once, and the change commits: no
/// acknowledgement stands in for content the member does not hold.
#[test]
fn native_recovering_primary_sends_the_content_again_to_a_member_that_lacks_it() {
    let (mut runtime, config) = shard("native-single-round-resend");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // The change and its content never reach B: the write stays prepared.
    fail_journal_calls(&runtime, &config, &b);
    let path = "/services/single/resend.bin";
    let operation = "single-round-resend";
    let bytes = b"content its named member is sent again";
    let outcome = write_at_authority(&runtime, &config, path, bytes, options(&[&p, &b]), operation);
    assert!(
        unknown_missing(&outcome).is_some_and(|(_, _, missing)| missing == vec![b.clone()]),
        "{outcome:?}"
    );
    runtime.clear_faults();
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    assert!(!holds_content(&runtime, &b, &record));
    // A restarted primary keeps no memory of what it sent to whom.
    runtime.stop_node(&p).unwrap();
    runtime.checkpoint_rpc_observation_window().unwrap();
    runtime.reopen_node(p.clone()).unwrap();
    let stat = write(&runtime, &p, path, bytes, options(&[&p, &b]), operation)
        .expect("the same operation id commits after the restart");
    assert_eq!(
        calls(&runtime, &p, &b, &STAGE_ROUTES),
        0,
        "the content travels with the prepared change, not as a staged transfer"
    );
    assert!(
        calls(&runtime, &p, &b, &[crate::DFS_DATA_METADATA_JOURNAL_BATCH_ROUTE]) >= 1,
        "the member's refusal is answered with the content"
    );
    let committed = change(&runtime, &p, &config, operation);
    assert_eq!(committed.digest, record.digest);
    assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
    assert!(
        holds_content(&runtime, &b, &committed),
        "the member acknowledged only once it held the content"
    );
    let (read_stat, read_bytes) = read(&runtime, &c, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Negative control `CommitWithoutHolder` and witness
/// `UnconfirmedOutsideHolderLeavesChangePrepared`: every write-set member
/// acknowledged, but the named holder outside the write set did not confirm.
/// The change stays prepared and invisible; the retry under the same
/// operation id sends the content again and commits that same change.
#[test]
fn native_commit_waits_for_the_named_holder_outside_the_write_set() {
    let (runtime, config) = shard("native-single-round-unconfirmed");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    shrink(&runtime, &config, &c, 2);
    for route in STAGE_ROUTES {
        runtime.install_fault(FaultRule {
            source: Some(p.clone()),
            target: Some(c.clone()),
            route: Some(route.into()),
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: FaultAction::BudgetExhausted,
        });
    }
    let path = "/services/single/unconfirmed.bin";
    let operation = "single-round-unconfirmed";
    let bytes = b"content its outside holder has not confirmed";
    let outcome = write_at_authority(&runtime, &config, path, bytes, options(&[&p, &c]), operation);
    assert_eq!(
        unknown_missing(&outcome),
        Some((2, 1, vec![c.clone()])),
        "W named holders must confirm, whatever the members acknowledged: {outcome:?}"
    );
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    // A member's copy shows a change a moment after its acknowledgement.
    wait_until(
        "the member holds the change it acknowledged",
        &runtime,
        &[&b],
        || {
            changes(&runtime, &b, &config, operation)
                .first()
                .map(|held| (held.digest.clone(), held.status))
                == Some((record.digest.clone(), DfsPreparedOperationStatus::Prepared))
        },
    );
    assert!(!holds_content(&runtime, &c, &record));
    {
        let service = primary(&runtime);
        assert!(
            service.lookup_sifs_path(path).unwrap().is_none(),
            "a change without its holders' confirmation is not visible"
        );
    }
    runtime.clear_faults();
    let stat = write(&runtime, &p, path, bytes, options(&[&p, &c]), operation)
        .expect("the retry supplies the bytes and commits");
    let committed = change(&runtime, &p, &config, operation);
    assert_eq!(committed.digest, record.digest);
    assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
    assert!(holds_content(&runtime, &c, &committed));
    let (read_stat, read_bytes) = read(&runtime, &b, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Model witness `RestartedPrimaryCommitsAcknowledgedChangeAgain`: the
/// primary stops between the members' acknowledgements. After its restart
/// the same operation id commits the change it prepared, once, with the
/// member holder confirming its content again.
#[test]
fn native_restarted_primary_commits_the_change_it_prepared() {
    let (mut runtime, config) = shard("native-single-round-restart");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // C stores the change, but its answer never reaches the primary.
    let gate = hold_replies(&runtime, &config, &c);
    let path = "/services/single/restart.bin";
    let operation = "single-round-restart";
    let bytes: &'static [u8] = b"content of a change its primary crashed over";
    let first = write_from(
        &runtime,
        &p,
        path,
        bytes,
        options(&[&p, &b]),
        operation,
        Duration::from_secs(4),
    )
    .recv_timeout(EVENT_BOUND)
    .expect("the caller's budget ends the first attempt");
    assert!(
        first.is_err(),
        "a change a member has not acknowledged is not answered: {first:?}"
    );
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    wait_until("the member holder stores the change", &runtime, &[&b], || {
        changes(&runtime, &b, &config, operation)
            .first()
            .is_some_and(|held| held.digest == record.digest)
    });
    assert!(holds_content(&runtime, &b, &record));
    runtime.stop_node(&p).unwrap();
    release(&gate);
    runtime.clear_faults();
    runtime.reopen_node(p.clone()).unwrap();
    let stat = write(&runtime, &p, path, bytes, options(&[&p, &b]), operation)
        .expect("the same operation id commits after the restart");
    let committed = change(&runtime, &p, &config, operation);
    assert_eq!(
        committed.digest, record.digest,
        "the restarted primary commits the change it prepared, not another"
    );
    assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
    let (read_stat, read_bytes) = read(&runtime, &c, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Witness `SuccessorConfirmsOutsideHolderBeforeCommit`, on the restart path:
/// the primary restarts over a change whose holder outside the write set
/// already stored the content. Recovery asks that holder, which confirms
/// without a second transfer, and commits.
#[test]
fn native_recovery_asks_the_holder_outside_the_write_set_before_it_commits() {
    let (mut runtime, config) = shard("native-single-round-ask");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    shrink(&runtime, &config, &c, 2);
    // B stores the change, but its answer never reaches the primary.
    let gate = hold_replies(&runtime, &config, &b);
    runtime.checkpoint_rpc_observation_window().unwrap();
    let path = "/services/single/ask.bin";
    let operation = "single-round-ask";
    let bytes: &'static [u8] = b"content its outside holder already stored";
    let first = write_from(
        &runtime,
        &p,
        path,
        bytes,
        options(&[&p, &c]),
        operation,
        Duration::from_secs(4),
    )
    .recv_timeout(EVENT_BOUND)
    .expect("the caller's budget ends the first attempt");
    assert!(first.is_err(), "{first:?}");
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    wait_until("the outside holder stores the content", &runtime, &[&c], || {
        holds_content(&runtime, &c, &record)
    });
    let sent_before = calls(&runtime, &p, &c, &STAGE_ROUTES);
    assert_eq!(sent_before, 1, "the content went to its holder once");
    runtime.stop_node(&p).unwrap();
    release(&gate);
    runtime.clear_faults();
    runtime.reopen_node(p.clone()).unwrap();
    let stat = write(&runtime, &p, path, bytes, options(&[&p, &c]), operation)
        .expect("the same operation id commits after the restart");
    assert!(
        calls(&runtime, &p, &c, &STAGE_ROUTES) > sent_before,
        "the recovering primary asks the holder outside the write set"
    );
    let committed = change(&runtime, &p, &config, operation);
    assert_eq!(committed.digest, record.digest);
    assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
    let (read_stat, read_bytes) = read(&runtime, &b, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// A required member the change names is removed from the write set before
/// it confirms. W of the named holders is enough: the change commits with
/// the holders that confirmed, and the receipt it sealed for the member that
/// never held the content is withdrawn with the commit, so that member is
/// repair work and not a recorded copy.
#[test]
fn native_named_member_removed_before_it_confirms_does_not_hold_the_write_back() {
    let (runtime, config) = shard("native-single-round-removed");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // Neither the change nor its content reaches C, and no repair restores
    // its copy while the test looks at what the commit recorded.
    fail_journal_calls(&runtime, &config, &c);
    for route in STAGE_ROUTES
        .into_iter()
        .chain([crate::DFS_DATA_REPAIR_REPLICA_ROUTE])
    {
        runtime.install_fault(FaultRule {
            source: Some(p.clone()),
            target: Some(c.clone()),
            route: Some(route.into()),
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: FaultAction::BudgetExhausted,
        });
    }
    let path = "/services/single/removed.bin";
    let operation = "single-round-removed";
    let bytes = b"content a removed member never received";
    let all = crate::DfsWriteOptions {
        policy: crate::DfsReplicationPolicy::new(2, 3).unwrap(),
        replica_candidates: vec![p.clone(), b.clone(), c.clone()],
        wait_for_commit: true,
        foreground_replica_repair: false,
    };
    let outcome = write_at_authority(&runtime, &config, path, bytes, all.clone(), operation);
    assert!(
        unknown_missing(&outcome).is_some_and(|(_, _, missing)| missing == vec![c.clone()]),
        "a required member has not acknowledged: {outcome:?}"
    );
    let record = change(&runtime, &p, &config, operation);
    let (holders, planned) = named(&record);
    assert_eq!(
        holders,
        [p.clone(), b.clone(), c.clone()].into_iter().collect(),
        "every desired replica that is a required member is named"
    );
    assert_eq!(planned, [b.clone(), c.clone()].into_iter().collect());
    shrink(&runtime, &config, &c, 2);
    let stat = write(&runtime, &p, path, bytes, all, operation)
        .expect("W named holders confirmed: the same change commits");
    let committed = change(&runtime, &p, &config, operation);
    assert_eq!(committed.digest, record.digest);
    assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
    assert!(holds_content(&runtime, &b, &committed));
    assert!(!holds_content(&runtime, &c, &committed));
    let tables = crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(&config),
        shard_root(&runtime, &p, &config),
    )
    .and_then(|backend| backend.export_table_snapshot())
    .unwrap()
    .tables;
    let recorded = tables
        .receipts
        .iter()
        .filter(|receipt| {
            receipt.receipt.object_id == stat.object_id
                && receipt.receipt.committed_version == stat.version
        })
        .map(|receipt| receipt.replica_node_id.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        recorded,
        [p.clone(), b.clone()].into_iter().collect(),
        "no receipt stands for the member that never confirmed"
    );
    let (read_stat, read_bytes) = read(&runtime, &b, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    assert!(!read_stat.current_locations.contains(&c));
    runtime.clear_faults();
    runtime.close().unwrap();
}

/// Wait until a member has taken the shard over from `p`.
fn taken_over(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    p: &NodeId,
    b: &NodeId,
    c: &NodeId,
) -> NodeId {
    let started = Instant::now();
    loop {
        let record = record_from(runtime, config, b).shard;
        if record.primary_node_id != *p {
            return record.primary_node_id;
        }
        assert!(
            started.elapsed() < EVENT_BOUND,
            "a member takes over:\n{}",
            event_log(runtime, &[b, c])
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Model witness `SuccessorCommitsAcknowledgedChange`: the primary committed
/// and answered, and is lost before any member learned of the commit. The
/// member that takes over holds the prepared change and commits it with the
/// same effects, without the old primary and without a second transfer.
#[test]
fn native_successor_commits_an_acknowledged_change_without_the_old_primary() {
    let (runtime, config) = shard("native-single-round-successor");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    let path = "/services/single/successor.bin";
    let base = write(&runtime, &c, path, b"before", options(&[&p, &b]), "single-round-base")
        .expect("the base version commits");
    for member in [&b, &c] {
        catch_up(&runtime, &config, member);
    }
    keep_with_paths(&runtime, &config, &[&b, &c]);
    let operation = "single-round-successor";
    let intent_id = crate::intent::stable_write_intent_id(&c, &base.object_id, operation);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let captured = Arc::new(Mutex::new(Vec::new()));
    for member in [&b, &c] {
        for route in JOURNAL_ROUTES {
            runtime.install_fault(FaultRule {
                source: Some(p.clone()),
                target: Some(member.clone()),
                route: Some(route.into()),
                call_id: None,
                origin: Some(RpcOrigin::RegisteredHost),
                remaining_hits: 32,
                action: FaultAction::PauseExactWriteCommitPublication {
                    operation_id: format!("write:{intent_id}"),
                    gate: Arc::clone(&gate),
                    captured: Arc::clone(&captured),
                },
            });
        }
    }
    let bytes = b"content the old primary acknowledged";
    let stat = write(&runtime, &c, path, bytes, options(&[&p, &b]), operation)
        .expect("the primary commits and answers");
    // A member's copy shows a change a moment after its acknowledgement; its
    // commit is held back from both.
    for member in [&b, &c] {
        wait_until(
            "each member holds the change but not its commit",
            &runtime,
            &[&b, &c],
            || {
                changes(&runtime, member, &config, operation)
                    .first()
                    .map(|held| held.status)
                    == Some(DfsPreparedOperationStatus::Prepared)
            },
        );
    }
    runtime.partition_node(
        &p,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(&runtime, &[&b, &c], &p);
    let successor = taken_over(&runtime, &config, &p, &b, &c);
    wait_until(
        "the successor commits the change it holds",
        &runtime,
        &[&b, &c],
        || {
            changes(&runtime, &successor, &config, operation)
                .iter()
                .any(|held| held.status == DfsPreparedOperationStatus::Committed)
        },
    );
    // B holds the content itself; the old primary's copy is cut off.
    let (read_stat, read_bytes) = read(&runtime, &b, path);
    assert_eq!(
        read_stat.version, stat.version,
        "{successor} commits the version the caller was answered"
    );
    assert_eq!(read_bytes, bytes);
    // The same operation id is answered from its commit. The cluster KV can
    // still be settling after the old primary's loss, so the caller retries.
    let again = retry_until_answered(&runtime, &c, path, bytes, options(&[&p, &b]), operation);
    assert_eq!(again.version, stat.version);
    runtime.clear_faults();
    release(&gate);
    runtime.close().unwrap();
}

/// Model witness `SuccessorCommitsChangeTheCallerNeverSawSucceed`: every
/// member acknowledged, but the primary is lost before it commits. The
/// member that takes over commits the change; the caller's retry under the
/// same operation id is answered from that commit.
#[test]
fn native_successor_commits_a_change_its_caller_never_saw_succeed() {
    let (runtime, config) = shard("native-single-round-unanswered");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    let path = "/services/single/unanswered.bin";
    let base = write(&runtime, &c, path, b"before", options(&[&p, &b]), "single-round-base")
        .expect("the base version commits");
    for member in [&b, &c] {
        catch_up(&runtime, &config, member);
    }
    keep_with_paths(&runtime, &config, &[&b, &c]);
    let operation = "single-round-unanswered";
    let intent_id = crate::intent::stable_write_intent_id(&c, &base.object_id, operation);
    let prepare = format!("write:{intent_id}");
    let hold = crate::metadata_backend::prepared_operation::hold_prepared_commit(
        &[shard_root(&runtime, &p, &config)],
        &prepare,
    );
    let bytes: &'static [u8] = b"content of a change its caller never saw succeed";
    let first = write_from(
        &runtime,
        &c,
        path,
        bytes,
        options(&[&p, &b]),
        operation,
        Duration::from_secs(4),
    )
    .recv_timeout(EVENT_BOUND)
    .expect("the caller's budget ends the first attempt");
    assert!(first.is_err(), "the primary cannot commit: {first:?}");
    wait_until(
        "both members hold the prepared change",
        &runtime,
        &[&b, &c],
        || {
            [&b, &c].into_iter().all(|member| {
                changes(&runtime, member, &config, operation)
                    .first()
                    .is_some_and(|held| held.status == DfsPreparedOperationStatus::Prepared)
            })
        },
    );
    let record = change(&runtime, &b, &config, operation);
    assert!(holds_content(&runtime, &b, &record));
    runtime.partition_node(
        &p,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(&runtime, &[&b, &c], &p);
    let successor = taken_over(&runtime, &config, &p, &b, &c);
    drop(hold);
    let started = Instant::now();
    let stat = loop {
        match write(&runtime, &c, path, bytes, options(&[&p, &b]), operation) {
            Ok(stat) => break stat,
            Err(error) => assert!(
                started.elapsed() < EVENT_BOUND,
                "the retry is answered by {successor}: {error:?}\n{}",
                event_log(&runtime, &[&b, &c])
            ),
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    assert_eq!(
        stat.version,
        crate::intent::stable_write_target_version(&c, &base.object_id, operation)
    );
    let committed = changes(&runtime, &successor, &config, operation);
    assert!(
        committed
            .iter()
            .any(|held| held.status == DfsPreparedOperationStatus::Committed),
        "the successor committed the change it held: {:?}",
        committed
            .iter()
            .map(|held| (&held.digest.operation_id, held.status))
            .collect::<Vec<_>>()
    );
    let (read_stat, read_bytes) = read(&runtime, &b, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// The intent a commit's unknown outcome names.
fn unknown_intent(outcome: &Result<crate::DfsStat, crate::DfsPosixError>) -> String {
    match outcome {
        Err(crate::DfsPosixError::Dfs(crate::DfsError::MetadataCommitOutcomeUnknown {
            operation_id,
            ..
        })) => operation_id
            .strip_prefix("write:")
            .expect("a write's prepared change")
            .to_string(),
        other => panic!("the commit is held: {other:?}"),
    }
}

/// Negative control `AbortAfterSend`: once its prepared change may have
/// reached a participant, a write is not aborted by its primary alone. The
/// abort resolves the change by committing it and answers with that commit.
#[test]
fn native_abort_after_the_change_was_sent_resolves_it_by_commit() {
    abort_after_send("native-single-round-abort-sent", false);
}

#[test]
fn native_routed_abort_returns_the_commit_that_resolved_its_open_intent() {
    abort_after_send("native-single-round-routed-abort", true);
}

fn abort_after_send(name: &str, routed: bool) {
    let (runtime, config) = shard(name);
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    let path = "/services/single/abort-sent.bin";
    let operation = "single-round-abort-sent";
    let bytes = b"content of a change that was sent";
    let root = shard_root(&runtime, &p, &config);
    let (refused, resolved, intent_id) = crate::runtime_host::with_daemon_dfs_exact_shard_service(
        runtime.data_dir(&p),
        &runtime.runtime_handle(),
        &config,
        operation,
        |service| {
            // The commit of whatever this call prepares is held: every
            // member acknowledges, and the change stays prepared.
            let hold = Arc::new(Mutex::new(None));
            let (held, held_root) = (Arc::clone(&hold), root.clone());
            crate::service_commit::BEFORE_CREATE_PREPARE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move |payload| {
                    *held.lock().unwrap() = Some(
                        crate::metadata_backend::prepared_operation::hold_prepared_commit(
                            std::slice::from_ref(&held_root),
                            &payload.operation_id,
                        ),
                    );
                }));
            });
            let first = service.posix_write_file_with_operation_id(
                path,
                bytes,
                options(&[&p, &b]),
                operation,
            );
            let intent_id = unknown_intent(&first);
            let refused = service.abort_pending_write(&intent_id);
            drop(hold.lock().unwrap().take());
            let resolved = if routed {
                // The outer abort observes an open row. Resolving the
                // existing prepare changes only its state to committed.
                let mut expected = service.coordinator.intent(&intent_id).unwrap().clone();
                assert_eq!(expected.state, crate::DfsWriteIntentState::AwaitingReceipts);
                expected.state = crate::DfsWriteIntentState::Committed;
                let request = crate::DfsNamespaceOperation::AbortPendingWrite {
                    path: path.to_owned(),
                    object_id: expected.object_id.clone(),
                    target_version: expected.target_version.clone(),
                    intent_id: intent_id.clone(),
                    write_operation_id: operation.to_owned(),
                };
                for _ in 0..2 {
                    let result = service
                        .abort_routed_pending_write(&p, &config.file_system_id, &request)
                        .unwrap();
                    assert_eq!(result, expected);
                }
                Ok(expected)
            } else {
                service.abort_pending_write(&intent_id)
            };
            (refused, resolved, intent_id)
        },
    )
    .unwrap();
    assert!(
        matches!(
            &refused,
            Err(error) if error.is_commit_outcome_unknown()
        ),
        "a change that may have reached a member is not aborted: {refused:?}"
    );
    for member in [&p, &b, &c] {
        let held = changes(&runtime, member, &config, operation);
        assert!(
            held.iter()
                .all(|record| record.status != DfsPreparedOperationStatus::Aborted),
            "{member} holds no aborted change: {:?}",
            held.iter().map(|record| record.status).collect::<Vec<_>>()
        );
    }
    let resolved = resolved.expect("the abort is answered with the commit");
    assert_eq!(resolved.intent_id, intent_id);
    assert_eq!(resolved.state, crate::DfsWriteIntentState::Committed);
    let (_, read_bytes) = read(&runtime, &c, path);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Mixed versions: while one metadata member does not advertise the
/// single-round write commit, the primary names a holder only after that
/// holder confirmed. The staged transfer runs unchanged.
#[test]
fn native_a_member_without_the_capability_keeps_the_staged_transfer() {
    let (runtime, config) = shard("native-single-round-mixed");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    runtime
        .withhold_single_round_write_commit_capability(&c)
        .unwrap();
    runtime.checkpoint_rpc_observation_window().unwrap();
    let path = "/services/single/mixed.bin";
    let operation = "single-round-mixed";
    let bytes = b"content staged before its change is prepared";
    let stat = write(&runtime, &p, path, bytes, options(&[&p, &b]), operation)
        .expect("the staged write commits");
    assert_eq!(
        calls(&runtime, &p, &b, &STAGE_ROUTES),
        1,
        "the content is staged on its holder first"
    );
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let (holders, planned) = named(&record);
    assert_eq!(holders, [p.clone(), b.clone()].into_iter().collect());
    assert!(
        planned.is_empty(),
        "every named holder confirmed before the change was prepared"
    );
    let (read_stat, read_bytes) = read(&runtime, &c, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Content that does not fit one message keeps its staged transfer and joins
/// the same commit point: its holder confirmed before the change named it,
/// and that holder's acknowledgement still answers for its content.
#[test]
fn native_content_larger_than_one_message_keeps_the_staged_transfer() {
    let (runtime, config) = shard("native-single-round-large");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    runtime.checkpoint_rpc_observation_window().unwrap();
    let path = "/services/single/large.bin";
    let operation = "single-round-large";
    let bytes = vec![0x5a_u8; crate::DFS_SINGLE_ROUND_CONTENT_MAX_BYTES as usize + 1];
    let stat = write(&runtime, &p, path, &bytes, options(&[&p, &b]), operation)
        .expect("the staged write commits");
    assert_eq!(
        calls(&runtime, &p, &b, &STAGE_ROUTES),
        1,
        "larger content is transferred to its holder first"
    );
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let (_, planned) = named(&record);
    assert!(planned.is_empty());
    assert!(holds_content(&runtime, &b, &record));
    let (read_stat, read_bytes) = read(&runtime, &c, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// W of 2 over every node as a desired replica, waiting for the commit.
fn every_node(nodes: &[&NodeId]) -> crate::DfsWriteOptions {
    crate::DfsWriteOptions {
        policy: crate::DfsReplicationPolicy::new(2, nodes.len()).unwrap(),
        replica_candidates: nodes.iter().map(|node| (*node).clone()).collect(),
        wait_for_commit: true,
        foreground_replica_repair: false,
    }
}

/// The holders `node`'s copy of the shard records for `version` of `object`:
/// its receipts, the object's locations and the version's.
fn recorded_holders(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    config: &DfsMetadataShardConfig,
    object: &crate::DfsObjectId,
    version: &crate::DfsVersion,
) -> (BTreeSet<NodeId>, BTreeSet<NodeId>, BTreeSet<NodeId>) {
    let tables = crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(config),
        shard_root(runtime, node, config),
    )
    .and_then(|backend| backend.export_table_snapshot())
    .unwrap()
    .tables;
    (
        tables
            .receipts
            .iter()
            .filter(|receipt| {
                receipt.receipt.object_id == *object && receipt.receipt.committed_version == *version
            })
            .map(|receipt| receipt.replica_node_id.clone())
            .collect(),
        tables
            .objects
            .iter()
            .filter(|current| current.object_id == *object && current.version == *version)
            .flat_map(|current| current.current_locations.iter().cloned())
            .collect(),
        tables
            .versions
            .iter()
            .filter(|record| record.object_id == *object && record.version == *version)
            .flat_map(|record| record.locations.iter().cloned())
            .collect(),
    )
}

/// The members of a three-member shard in takeover order once the primary
/// is lost: with equal journals the lower node id ranks first.
fn ranked_members(config: &DfsMetadataShardConfig) -> (NodeId, NodeId) {
    let mut members = config.replica_node_ids[..2].to_vec();
    members.sort();
    (members[0].clone(), members[1].clone())
}

/// What recovering `record` on `node`'s own copy of the shard answers.
fn recover_at(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    node: &NodeId,
    record: DfsPreparedOperationRecord,
    purpose: &str,
) -> Result<bool, crate::DfsError> {
    let current = record_from(runtime, config, node).shard;
    assert_eq!(current.primary_node_id, *node, "{node} serves the shard");
    crate::runtime_host::with_daemon_dfs_exact_shard_service(
        runtime.data_dir(node),
        &runtime.runtime_handle(),
        &current,
        purpose,
        |service| service.recover_one_prepared_operation(record),
    )
    .expect("the shard's primary opens its service")
}

/// The confirmed and missing holders a recovery that stayed short of W names.
fn holders_missing(outcome: &Result<bool, crate::DfsError>) -> Option<(usize, usize, Vec<NodeId>)> {
    match outcome {
        Err(crate::DfsError::MetadataCommitOutcomeUnknown {
            cause:
                crate::DfsCommitOutcomeUnknownCause::AcknowledgementsMissing {
                    required,
                    acknowledged,
                    missing,
                },
            ..
        }) => Some((*required, *acknowledged, missing.clone())),
        _ => None,
    }
}

/// What recovering `record` on `successor` answers once `member`, the other
/// member of its write set, has answered the round. A recovery asked for
/// right after a takeover, or after the successor reopens, can run its round
/// before that member answers. It then names the member as unacknowledged,
/// which says nothing of the holders, and the successor runs the round again
/// by itself; such an attempt is asked again here.
fn recover_once_answered_by(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    successor: &NodeId,
    member: &NodeId,
    record: &DfsPreparedOperationRecord,
    purpose: &str,
) -> Result<bool, crate::DfsError> {
    let started = Instant::now();
    loop {
        let outcome = recover_at(runtime, config, successor, record.clone(), purpose);
        if !holders_missing(&outcome).is_some_and(|(_, _, missing)| missing.contains(member)) {
            return outcome;
        }
        assert!(
            started.elapsed() < EVENT_BOUND,
            "{member} answers {successor}'s recovery round: {outcome:?}\n{}",
            event_log(runtime, &[successor, member])
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Whether `node` holds a committed change for `operation`.
fn committed_at(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    config: &DfsMetadataShardConfig,
    operation: &str,
) -> bool {
    changes(runtime, node, config, operation)
        .iter()
        .any(|held| held.status == DfsPreparedOperationStatus::Committed)
}

/// The same write under `operation` through `node`'s client until it is
/// answered: the caller's retry.
fn retry_until_answered(
    runtime: &DfsTestRuntime,
    node: &NodeId,
    path: &str,
    bytes: &[u8],
    options: crate::DfsWriteOptions,
    operation: &str,
) -> crate::DfsStat {
    let started = Instant::now();
    loop {
        match write(runtime, node, path, bytes, options.clone(), operation) {
            Ok(stat) => return stat,
            Err(error) => assert!(
                started.elapsed() < EVENT_BOUND,
                "the retry under {operation} is answered: {error:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A commit that leaves a named holder unconfirmed records nothing for it:
/// the commit record lists that holder, and no copy of the shard, after a
/// restart and after a replay of the journal, holds a receipt or a location
/// for it. Every desired replica is named; the commit needs W of them.
#[test]
fn native_commit_records_no_receipt_for_a_named_holder_that_did_not_confirm() {
    let (mut runtime, config) = shard("native-single-round-unrecorded");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    shrink(&runtime, &config, &c, 2);
    // The content never reaches C, and no repair restores its copy while the
    // test looks at what the commit recorded.
    for route in STAGE_ROUTES
        .into_iter()
        .chain([crate::DFS_DATA_REPAIR_REPLICA_ROUTE])
    {
        runtime.install_fault(FaultRule {
            source: Some(p.clone()),
            target: Some(c.clone()),
            route: Some(route.into()),
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: FaultAction::BudgetExhausted,
        });
    }
    let path = "/services/single/unrecorded.bin";
    let operation = "single-round-unrecorded";
    let bytes = b"content one named holder never confirmed";
    let stat = write(&runtime, &p, path, bytes, every_node(&[&p, &b, &c]), operation)
        .expect("W named holders confirmed: the write commits without the third");
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let (holders, planned) = named(&record);
    assert_eq!(
        holders,
        [p.clone(), b.clone(), c.clone()].into_iter().collect(),
        "every desired replica is named"
    );
    assert_eq!(planned, [b.clone(), c.clone()].into_iter().collect());
    assert_eq!(
        record.committed_entry.as_ref().unwrap().unconfirmed_holders,
        vec![c.clone()],
        "the commit record lists the holder it left unconfirmed"
    );
    assert!(!holds_content(&runtime, &c, &record));
    let confirmed = [p.clone(), b.clone()].into_iter().collect::<BTreeSet<_>>();
    wait_until("every copy of the shard applies the commit", &runtime, &[&b, &c], || {
        [&b, &c]
            .into_iter()
            .all(|node| committed_at(&runtime, node, &config, operation))
    });
    // The primary stops after the commit and replays what it wrote.
    runtime.stop_node(&p).unwrap();
    runtime.reopen_node(p.clone()).unwrap();
    for node in [&p, &b, &c] {
        let (receipts, object_locations, version_locations) =
            recorded_holders(&runtime, node, &config, &stat.object_id, &stat.version);
        assert_eq!(receipts, confirmed, "{node} holds no receipt for C");
        assert_eq!(object_locations, confirmed, "{node} routes no read to C");
        assert_eq!(version_locations, confirmed, "{node} records no copy on C");
    }
    // A replay of the primary's journal from its first entry rebuilds the
    // same tables: nothing but the commit record decides what it recorded.
    let entries = crate::LocalSobjMetadataBackend::open_for_inspection(
        shard_id_of(&config),
        shard_root(&runtime, &p, &config),
    )
    .unwrap()
    .journal_batch_since_limited(0, usize::MAX, usize::MAX)
    .unwrap()
    .expect("the shard journal")
    .entries;
    let recorded = |tables: &crate::metadata_tables::DfsMetadataTables| {
        tables
            .receipts
            .keys()
            .filter(|(object, version, _)| *object == stat.object_id && *version == stat.version)
            .map(|(_, _, node)| node.clone())
            .collect::<BTreeSet<_>>()
    };
    let mut replayed = crate::metadata_tables::DfsMetadataTables::default();
    let mut prepared = None;
    for entry in &entries {
        if matches!(
            &entry.mutation,
            crate::DfsMetadataMutation::CommitPreparedOperationV7 { digest, .. }
                if *digest == record.digest
        ) {
            prepared = Some(replayed.clone());
        }
        replayed
            .apply_checked(crate::metadata_replay::table_op_for_native_journal_entry(entry).unwrap())
            .unwrap();
    }
    assert_eq!(
        recorded(&replayed),
        confirmed,
        "the replayed journal records a receipt for no unconfirmed holder"
    );
    // The metadata kernel is a gate of its own. While the change is only
    // prepared it records the receipt of the holder that had confirmed and
    // no planned one; a commit may leave only planned holders unrecorded,
    // and only while W named holders remain.
    let prepared = prepared.expect("the journal holds the change's commit");
    assert_eq!(recorded(&prepared), [p.clone()].into_iter().collect());
    let body = prepared
        .prepared_operations_v7
        .get(&record.digest.operation_id)
        .expect("the prepared change")
        .clone();
    let commit = |unconfirmed: &[&NodeId]| {
        let mut unconfirmed = unconfirmed
            .iter()
            .map(|node| (*node).clone())
            .collect::<Vec<_>>();
        unconfirmed.sort();
        crate::metadata_backend::prepared_operation::validate_prepared_operation_commit(
            &prepared,
            &body,
            &unconfirmed,
        )
    };
    commit(&[&c]).expect("W holders remain confirmed");
    commit(&[]).expect("every named holder may be recorded");
    assert!(
        matches!(commit(&[&b, &c]), Err(crate::MetadataBackendError::Serde(message))
            if message == "prepared operation lacks its content W threshold"),
        "the kernel counts W without the unconfirmed holders"
    );
    assert!(
        matches!(commit(&[&p]), Err(crate::MetadataBackendError::Serde(message))
            if message == "commit leaves a recorded content holder unconfirmed"),
        "a receipt recorded with the prepare stays recorded"
    );
    // A commit record that names no unconfirmed holder keeps its encoding.
    let commit_entry = entries
        .iter()
        .find(|entry| {
            matches!(
                &entry.mutation,
                crate::DfsMetadataMutation::CommitPreparedOperationV7 { digest, .. }
                    if *digest == record.digest
            )
        })
        .unwrap();
    let encoded = serde_json::to_value(&commit_entry.mutation).unwrap();
    assert_eq!(
        encoded["unconfirmed_holders"],
        serde_json::json!([c.to_string()])
    );
    let mut every_holder = commit_entry.mutation.clone();
    if let crate::DfsMetadataMutation::CommitPreparedOperationV7 {
        unconfirmed_holders,
        ..
    } = &mut every_holder
    {
        unconfirmed_holders.clear();
    }
    assert!(
        serde_json::to_value(&every_holder)
            .unwrap()
            .get("unconfirmed_holders")
            .is_none()
    );
    let (read_stat, read_bytes) = read(&runtime, &b, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    assert!(!read_stat.current_locations.contains(&c));
    runtime.clear_faults();
    runtime.close().unwrap();
}

/// A change a successor holds as a named holder without the content: the
/// frames reached that member without the content, as a recovery round sends
/// them, the member refused its acknowledgement, and the primary is lost.
struct SuccessorWithoutContent {
    runtime: DfsTestRuntime,
    config: DfsMetadataShardConfig,
    /// The member the change names, which takes the shard over.
    holder: NodeId,
    /// The other member, which acknowledged the frames and requested the
    /// write.
    requester: NodeId,
    record: DfsPreparedOperationRecord,
    path: &'static str,
    operation: &'static str,
    bytes: &'static [u8],
    options: crate::DfsWriteOptions,
}

fn successor_named_a_holder_without_the_content(
    name: &str,
    path: &'static str,
    operation: &'static str,
) -> SuccessorWithoutContent {
    let (runtime, config) = shard(name);
    let p = config.primary_node_id.clone();
    let (holder, requester) = ranked_members(&config);
    keep_with_paths(&runtime, &config, &[&holder, &requester]);
    // The change and its content never reach the member it names: neither
    // the round that carries the content with the change, nor a stage of the
    // content alone, which the primary's writes turn sends at once when the
    // round fails.
    fail_journal_calls(&runtime, &config, &holder);
    for _ in 0..4 {
        runtime.install_fault(crate::test_runtime::FaultRule {
            source: Some(p.clone()),
            target: Some(holder.clone()),
            route: Some(crate::DFS_DATA_STAGE_BLOB_ROUTE.into()),
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: crate::test_runtime::FaultAction::BudgetExhausted,
        });
    }
    let bytes: &'static [u8] = b"content its successor was named for and never received";
    let options = options(&[&p, &holder]);
    let first = write_from(
        &runtime,
        &requester,
        path,
        bytes,
        options.clone(),
        operation,
        Duration::from_secs(4),
    )
    .recv_timeout(EVENT_BOUND)
    .expect("the caller's budget ends the first attempt");
    assert!(first.is_err(), "the named member acknowledged nothing: {first:?}");
    // The frames reach the member below; the content still does not.
    runtime.clear_route_faults(crate::DFS_METADATA_JOURNAL_BATCH_ROUTE);
    runtime.clear_route_faults(crate::DFS_DATA_METADATA_JOURNAL_BATCH_ROUTE);
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    let (holders, planned) = named(&record);
    assert_eq!(holders, [p.clone(), holder.clone()].into_iter().collect());
    assert_eq!(planned, [holder.clone()].into_iter().collect());
    // A recovery round sends the frames without the content: the member
    // persists them and refuses its acknowledgement.
    let (command, _) = probe_command(
        &runtime,
        &config,
        &holder,
        &record,
        "single-round-frames-only",
        true,
        None,
    );
    let refused = ask_member(&runtime, &p, &holder, &command);
    assert_eq!(
        refused.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "{refused:?}"
    );
    // The frames are durable on the member all the same: an empty
    // confirmation finds the change there and is refused for the content.
    let (confirmation, _) = probe_command(
        &runtime,
        &config,
        &holder,
        &record,
        "single-round-frames-held",
        false,
        None,
    );
    let refused_again = ask_member(&runtime, &p, &holder, &confirmation);
    assert_eq!(
        refused_again.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "the member holds the change it did not acknowledge: {refused_again:?}"
    );
    assert!(!holds_content(&runtime, &holder, &record));
    runtime.partition_node(
        &p,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(&runtime, &[&holder, &requester], &p);
    let successor = taken_over(&runtime, &config, &p, &holder, &requester);
    assert_eq!(successor, holder, "the named member ranks first and takes over");
    SuccessorWithoutContent {
        runtime,
        config,
        holder,
        requester,
        record,
        path,
        operation,
        bytes,
        options,
    }
}

impl SuccessorWithoutContent {
    /// The successor's recovery of the change leaves it prepared: the old
    /// primary is confirmed by the change, the successor is not, and no
    /// member's acknowledgement stands in for a second copy.
    fn recovery_leaves_the_change_prepared(&self, purpose: &str) {
        let outcome = recover_once_answered_by(
            &self.runtime,
            &self.config,
            &self.holder,
            &self.requester,
            &self.record,
            purpose,
        );
        assert_eq!(
            holders_missing(&outcome),
            Some((2, 1, vec![self.holder.clone()])),
            "a successor without the content does not confirm itself: {outcome:?}"
        );
        for member in [&self.holder, &self.requester] {
            assert!(
                !committed_at(&self.runtime, member, &self.config, self.operation),
                "{member} holds no commit of a change with one copy"
            );
        }
        let current = record_from(&self.runtime, &self.config, &self.holder).shard;
        let visible = crate::runtime_host::with_daemon_dfs_exact_shard_service(
            self.runtime.data_dir(&self.holder),
            &self.runtime.runtime_handle(),
            &current,
            purpose,
            |service| service.lookup_sifs_path(self.path),
        )
        .unwrap()
        .unwrap();
        assert!(visible.is_none(), "the version is not visible");
    }

    /// The caller's retry supplies the bytes: the successor then holds the
    /// content and commits the change it held.
    fn retry_supplies_the_content_and_commits(&self) {
        let stat = retry_until_answered(
            &self.runtime,
            &self.requester,
            self.path,
            self.bytes,
            self.options.clone(),
            self.operation,
        );
        assert!(committed_at(
            &self.runtime,
            &self.holder,
            &self.config,
            self.operation
        ));
        assert!(
            holds_content(&self.runtime, &self.holder, &self.record),
            "the successor commits only once it holds the content"
        );
        // The other copy is on the lost primary: the successor serves its own.
        let (read_stat, read_bytes) = read(&self.runtime, &self.holder, self.path);
        assert_eq!(read_stat.version, stat.version);
        assert_eq!(read_bytes, self.bytes);
    }
}

/// Negative control `SelfConfirmWithoutContent`: the member that takes over
/// is a named holder that never received the content. It does not count
/// itself, so the change, whose only copy is on the lost primary, stays
/// prepared and invisible until the caller's retry supplies the bytes.
#[test]
fn native_successor_named_a_holder_without_the_content_does_not_commit() {
    let case = successor_named_a_holder_without_the_content(
        "native-single-round-successor-lacks",
        "/services/single/successor-lacks.bin",
        "single-round-successor-lacks",
    );
    case.recovery_leaves_the_change_prepared("single-round-successor-lacks");
    case.retry_supplies_the_content_and_commits();
    case.runtime.close().unwrap();
}

/// The same position after a restart: a primary that restarts as a named
/// holder without the content confirms itself no more than a successor does.
#[test]
fn native_restarted_primary_named_a_holder_without_the_content_does_not_commit() {
    let mut case = successor_named_a_holder_without_the_content(
        "native-single-round-restart-lacks",
        "/services/single/restart-lacks.bin",
        "single-round-restart-lacks",
    );
    case.recovery_leaves_the_change_prepared("single-round-restart-lacks-before");
    case.runtime.stop_node(&case.holder).unwrap();
    case.runtime.reopen_node(case.holder.clone()).unwrap();
    case.recovery_leaves_the_change_prepared("single-round-restart-lacks-after");
    case.retry_supplies_the_content_and_commits();
    case.runtime.close().unwrap();
}

/// Model witness `LostMemberMessageLeavesNothingToRecover`: the prepared
/// change reached no member before its primary was lost. The member that
/// takes over holds nothing of it, so nothing commits and nothing is visible.
#[test]
fn native_lost_member_message_leaves_the_successor_nothing_to_recover() {
    let (runtime, config) = shard("native-single-round-lost-message");
    let p = config.primary_node_id.clone();
    let (first_ranked, requester) = ranked_members(&config);
    keep_with_paths(&runtime, &config, &[&first_ranked, &requester]);
    for member in [&first_ranked, &requester] {
        fail_journal_calls(&runtime, &config, member);
    }
    let path = "/services/single/lost-message.bin";
    let operation = "single-round-lost-message";
    let bytes: &'static [u8] = b"content of a change that reached no member";
    let first = write_from(
        &runtime,
        &requester,
        path,
        bytes,
        options(&[&p, &first_ranked]),
        operation,
        Duration::from_secs(4),
    )
    .recv_timeout(EVENT_BOUND)
    .expect("the caller's budget ends the first attempt");
    assert!(first.is_err(), "no member acknowledged: {first:?}");
    assert_eq!(
        change(&runtime, &p, &config, operation).status,
        DfsPreparedOperationStatus::Prepared,
        "the primary prepared the change"
    );
    runtime.clear_faults();
    runtime.partition_node(
        &p,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(&runtime, &[&first_ranked, &requester], &p);
    let successor = taken_over(&runtime, &config, &p, &first_ranked, &requester);
    let current = record_from(&runtime, &config, &successor).shard;
    let (pending, visible) = crate::runtime_host::with_daemon_dfs_exact_shard_service(
        runtime.data_dir(&successor),
        &runtime.runtime_handle(),
        &current,
        operation,
        |service| {
            // Recovery of everything the successor holds finds no change of
            // this write.
            service
                .recover_durable_namespace_prepares_until_cancelled(&|| false)
                .expect("the successor recovers what it holds");
            (
                service
                    .metadata_backend()
                    .unwrap()
                    .prepared_operations_on_shard(&shard_id_of(&config))
                    .unwrap(),
                service.lookup_sifs_path(path).unwrap(),
            )
        },
    )
    .unwrap();
    assert!(
        pending.iter().all(|held| {
            held.terminal_intent
                .as_ref()
                .is_none_or(|intent| intent.operation_id.as_deref() != Some(operation))
        }),
        "the successor holds no change of the write"
    );
    assert!(visible.is_none(), "nothing of the write is visible");
    for member in [&first_ranked, &requester] {
        assert!(changes(&runtime, member, &config, operation).is_empty());
    }
    runtime.close().unwrap();
}

/// A shard of the primary and two members on the write-set protocol that
/// accepts content W of 2, with a fourth node that is no member of the shard:
/// a content holder beside a write set that still meets its floor once the
/// primary is lost, and that no write-set change brings into it. Returns the
/// member that takes over then, the other member and the outside node.
fn shard_with_outside_node(name: &str) -> (DfsTestRuntime, DfsMetadataShardConfig, [NodeId; 3]) {
    let (runtime, service, config) =
        crate::test_support::current_native_metadata_service_with_kv_voters(name, 4, "/services")
            .unwrap();
    drop(service);
    assert!(runtime.kv_voters());
    let (runtime, config) =
        super::commit_native_tests::switch_services(runtime, config, Some((2, 3)));
    raise_n(&runtime, &config, 2);
    {
        let mut service = primary(&runtime);
        directory(&mut service, "/services/single");
    }
    for member in &config.replica_node_ids {
        catch_up(&runtime, &config, member);
    }
    let outside = config.replica_node_ids[2].clone();
    let removal = build_metadata_write_set_remove(
        &super::commit_native_tests::cut(&runtime, &config),
        &[outside.clone()].into_iter().collect(),
        &DfsMetadataShardBounds { w_floor: 2, n: 3 },
        3,
        false,
    )
    .unwrap();
    super::commit_native_tests::submit(&runtime, &config, &removal);
    // A node that does not advertise the write-set protocol is never
    // recruited: the outside node stays a content holder only.
    runtime
        .withhold_metadata_write_set_capability(&outside)
        .unwrap();
    for node in members(&config) {
        runtime.wait_published_configuration_current(&node).unwrap();
    }
    let (successor, other) = ranked_members(&config);
    (runtime, config, [successor, other, outside])
}

/// A change its primary could not commit, on a write set of the primary and
/// two members with its second holder outside the write set, once the
/// primary is lost and the first-ranked member has taken over.
struct SuccessorWithOutsideHolder {
    runtime: DfsTestRuntime,
    config: DfsMetadataShardConfig,
    successor: NodeId,
    requester: NodeId,
    outside: NodeId,
    record: DfsPreparedOperationRecord,
    base: crate::DfsStat,
    path: &'static str,
    operation: &'static str,
    bytes: &'static [u8],
    options: crate::DfsWriteOptions,
}

/// What the successor finds of the holder outside the write set.
enum OutsideHolder {
    /// It stores the content, and its answers to the members are held at
    /// the returned gate.
    AnswersHeld,
    /// It never received the content.
    WithoutContent,
    /// It stores the content and no node can reach it.
    Unreachable,
}

fn successor_with_a_holder_outside_the_write_set(
    name: &str,
    path: &'static str,
    operation: &'static str,
    found: OutsideHolder,
) -> (SuccessorWithOutsideHolder, Arc<tokio::sync::Semaphore>) {
    let stored = !matches!(found, OutsideHolder::WithoutContent);
    let (runtime, config, [first_ranked, requester, outside]) = shard_with_outside_node(name);
    let p = config.primary_node_id.clone();
    let options = options(&[&p, &outside]);
    let base = write(
        &runtime,
        &requester,
        path,
        b"before",
        options.clone(),
        "single-round-base",
    )
    .expect("the base version commits");
    for member in [&first_ranked, &requester] {
        catch_up(&runtime, &config, member);
    }
    keep_with_paths(&runtime, &config, &[&first_ranked, &requester]);
    let intent_id = crate::intent::stable_write_intent_id(&requester, &base.object_id, operation);
    // The primary acknowledges nothing: its commit is held, or its holder
    // never confirms.
    let hold = crate::metadata_backend::prepared_operation::hold_prepared_commit(
        &[shard_root(&runtime, &p, &config)],
        &format!("write:{intent_id}"),
    );
    let stage_fault = |source: &NodeId| {
        for route in STAGE_ROUTES {
            runtime.install_fault(FaultRule {
                source: Some(source.clone()),
                target: Some(outside.clone()),
                route: Some(route.into()),
                call_id: None,
                origin: None,
                remaining_hits: 32,
                action: FaultAction::BudgetExhausted,
            });
        }
    };
    if !stored {
        stage_fault(&p);
    }
    let bytes: &'static [u8] = b"content whose second holder is outside the write set";
    let first = write_from(
        &runtime,
        &requester,
        path,
        bytes,
        options.clone(),
        operation,
        Duration::from_secs(4),
    )
    .recv_timeout(EVENT_BOUND)
    .expect("the caller's budget ends the first attempt");
    assert!(first.is_err(), "the primary cannot commit: {first:?}");
    wait_until(
        "both members hold the prepared change",
        &runtime,
        &[&first_ranked, &requester],
        || {
            [&first_ranked, &requester].into_iter().all(|member| {
                changes(&runtime, member, &config, operation)
                    .first()
                    .is_some_and(|held| held.status == DfsPreparedOperationStatus::Prepared)
            })
        },
    );
    let record = change(&runtime, &first_ranked, &config, operation);
    let (holders, planned) = named(&record);
    assert_eq!(holders, [p.clone(), outside.clone()].into_iter().collect());
    assert_eq!(planned, [outside.clone()].into_iter().collect());
    if stored {
        wait_until(
            "the outside holder stores the content",
            &runtime,
            &[&first_ranked, &requester],
            || holds_content(&runtime, &outside, &record),
        );
    } else {
        assert!(!holds_content(&runtime, &outside, &record));
    }
    runtime.clear_faults();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    if matches!(found, OutsideHolder::Unreachable) {
        runtime.partition_node(
            &outside,
            Partition {
                kv: false,
                dfs: true,
            },
        );
    }
    for member in [&first_ranked, &requester] {
        match found {
            OutsideHolder::AnswersHeld => {
                for route in STAGE_ROUTES {
                    runtime.install_fault(FaultRule {
                        source: Some(member.clone()),
                        target: Some(outside.clone()),
                        route: Some(route.into()),
                        call_id: None,
                        origin: None,
                        remaining_hits: 32,
                        action: FaultAction::PauseAfterDispatch(Arc::clone(&gate)),
                    });
                }
            }
            OutsideHolder::WithoutContent | OutsideHolder::Unreachable => {}
        }
    }
    runtime.partition_node(
        &p,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(&runtime, &[&first_ranked, &requester], &p);
    let successor = taken_over(&runtime, &config, &p, &first_ranked, &requester);
    assert_eq!(successor, first_ranked, "the first-ranked member takes over");
    drop(hold);
    (
        SuccessorWithOutsideHolder {
            runtime,
            config,
            successor,
            requester,
            outside,
            record,
            base,
            path,
            operation,
            bytes,
            options,
        },
        gate,
    )
}

impl SuccessorWithOutsideHolder {
    /// The successor's recovery leaves the change prepared and the previous
    /// version current: the old primary is confirmed by the change, and the
    /// holder outside the write set is not.
    fn recovery_leaves_the_change_prepared(&self) {
        let outcome = recover_once_answered_by(
            &self.runtime,
            &self.config,
            &self.successor,
            &self.requester,
            &self.record,
            self.operation,
        );
        assert_eq!(
            holders_missing(&outcome),
            Some((2, 1, vec![self.outside.clone()])),
            "every member acknowledged, and the commit still needs W confirmed holders: {outcome:?}"
        );
        for member in [&self.successor, &self.requester] {
            assert!(!committed_at(
                &self.runtime,
                member,
                &self.config,
                self.operation
            ));
        }
        let current = record_from(&self.runtime, &self.config, &self.successor).shard;
        let visible = crate::runtime_host::with_daemon_dfs_exact_shard_service(
            self.runtime.data_dir(&self.successor),
            &self.runtime.runtime_handle(),
            &current,
            self.operation,
            |service| service.lookup_sifs_path(self.path),
        )
        .unwrap()
        .unwrap()
        .expect("the base version");
        assert_eq!(
            visible.version, self.base.version,
            "the change is not visible"
        );
    }

    fn committed_and_readable(&self, version: &crate::DfsVersion) {
        assert!(committed_at(
            &self.runtime,
            &self.successor,
            &self.config,
            self.operation
        ));
        assert!(holds_content(&self.runtime, &self.outside, &self.record));
        // The other copy is on the lost primary: the holder serves its own.
        let (read_stat, read_bytes) = read(&self.runtime, &self.outside, self.path);
        assert_eq!(read_stat.version, *version);
        assert_eq!(read_bytes, self.bytes);
    }
}

/// Model witness `SuccessorConfirmsOutsideHolderBeforeCommit`: the member
/// that takes over asks the named holder outside the write set, which
/// already stores the content, and commits on its confirmation without a
/// second transfer and without the old primary. While the holder's answer is
/// held the successor's recovery does not commit, whatever its members
/// acknowledged.
#[test]
fn native_successor_confirms_the_holder_outside_the_write_set_before_it_commits() {
    let (case, answers) = successor_with_a_holder_outside_the_write_set(
        "native-single-round-successor-asks",
        "/services/single/successor-asks.bin",
        "single-round-successor-asks",
        OutsideHolder::AnswersHeld,
    );
    // The successor republishes the change it holds and starts its round.
    wait_until(
        "the successor recovers the change it holds",
        &case.runtime,
        &[&case.successor, &case.requester],
        || changes(&case.runtime, &case.successor, &case.config, case.operation).len() >= 2,
    );
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        !committed_at(&case.runtime, &case.successor, &case.config, case.operation),
        "the commit waits for the holder outside the write set to answer"
    );
    release(&answers);
    wait_until(
        "the successor commits on the holder's confirmation",
        &case.runtime,
        &[&case.successor, &case.requester],
        || committed_at(&case.runtime, &case.successor, &case.config, case.operation),
    );
    let version = crate::intent::stable_write_target_version(
        &case.requester,
        &case.base.object_id,
        case.operation,
    );
    case.committed_and_readable(&version);
    case.runtime.clear_faults();
    case.runtime.close().unwrap();
}

/// Negative control `CommitWithoutHolder` at a successor: every member of
/// the successor's write set acknowledged, the named holder outside it never
/// received the content, and the successor holds none to send. The change
/// stays prepared until the caller's retry supplies the bytes; the successor
/// then sends them to the holder and commits on its confirmation.
#[test]
fn native_successor_does_not_commit_without_the_holder_outside_the_write_set() {
    let (case, _) = successor_with_a_holder_outside_the_write_set(
        "native-single-round-successor-waits",
        "/services/single/successor-waits.bin",
        "single-round-successor-waits",
        OutsideHolder::WithoutContent,
    );
    case.recovery_leaves_the_change_prepared();
    let stat = retry_until_answered(
        &case.runtime,
        &case.requester,
        case.path,
        case.bytes,
        case.options.clone(),
        case.operation,
    );
    case.committed_and_readable(&stat.version);
    case.runtime.close().unwrap();
}

/// Model witness `UnconfirmedOutsideHolderLeavesChangePrepared`, and what
/// ends it: the successor cannot reach the named holder outside the write
/// set, so the change stays prepared. The caller's retry waits at the
/// successor, and when the successor's path to that holder comes back the
/// round runs again, the holder confirms the content it stores and the
/// waiting retry is answered with the commit.
#[test]
fn native_change_short_of_a_holder_runs_again_when_the_path_to_it_returns() {
    let (case, _) = successor_with_a_holder_outside_the_write_set(
        "native-single-round-path-back",
        "/services/single/path-back.bin",
        "single-round-path-back",
        OutsideHolder::Unreachable,
    );
    case.recovery_leaves_the_change_prepared();
    // The retry's budget is longer than the test waits: only the path's
    // return answers it in time.
    let waiting = write_from(
        &case.runtime,
        &case.requester,
        case.path,
        case.bytes,
        case.options.clone(),
        case.operation,
        EVENT_BOUND * 2,
    );
    assert!(
        matches!(
            waiting.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "the retry waits while the holder cannot be reached"
    );
    assert!(!committed_at(
        &case.runtime,
        &case.successor,
        &case.config,
        case.operation
    ));
    case.runtime
        .partition_node(&case.outside, Partition::default());
    let started = Instant::now();
    let answered = loop {
        // The network loses the holder and finds it again.
        case.runtime.set_peer_verdict(
            &case.successor,
            &case.outside,
            sinomo_core::network::PeerPathVerdict::NoPath,
            false,
        );
        std::thread::sleep(Duration::from_millis(300));
        case.runtime.set_peer_verdict(
            &case.successor,
            &case.outside,
            sinomo_core::network::PeerPathVerdict::Path,
            false,
        );
        match waiting.recv_timeout(Duration::from_secs(3)) {
            Ok(answered) => break answered,
            Err(mpsc::RecvTimeoutError::Timeout) => assert!(
                started.elapsed() < EVENT_BOUND,
                "the path's return runs the waiting write again"
            ),
            Err(mpsc::RecvTimeoutError::Disconnected) => panic!("the retry ended unanswered"),
        }
    };
    let stat = answered.expect("the holder confirmed and the waiting retry is answered");
    case.committed_and_readable(&stat.version);
    case.runtime.close().unwrap();
}

/// Negative control `AbortAfterSend`, after a restart: a primary that
/// restarts no longer knows that its prepared change reached no participant,
/// so it resolves the change by commit and never aborts it alone.
#[test]
fn native_abort_after_a_restart_resolves_the_prepared_change_by_commit() {
    let (mut runtime, config) =
        switched_with_kv_voters("native-single-round-abort-restart", None);
    let p = config.primary_node_id.clone();
    {
        let mut service = primary(&runtime);
        directory(&mut service, "/services/single");
    }
    for member in &config.replica_node_ids {
        catch_up(&runtime, &config, member);
    }
    for member in config.replica_node_ids.iter().rev() {
        shrink(&runtime, &config, member, 1);
    }
    let path = "/services/single/abort-restart.bin";
    let operation = "single-round-abort-restart";
    let root = shard_root(&runtime, &p, &config);
    let hold = Arc::new(Mutex::new(None));
    let intent_id = crate::runtime_host::with_daemon_dfs_exact_shard_service(
        runtime.data_dir(&p),
        &runtime.runtime_handle(),
        &config,
        operation,
        |service| {
            let (held, held_root) = (Arc::clone(&hold), root.clone());
            crate::service_commit::BEFORE_CREATE_PREPARE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move |payload| {
                    *held.lock().unwrap() = Some(
                        crate::metadata_backend::prepared_operation::hold_prepared_commit(
                            std::slice::from_ref(&held_root),
                            &payload.operation_id,
                        ),
                    );
                }));
            });
            let first = service.posix_write_file_with_operation_id(
                path,
                b"content of a change its primary restarted over",
                crate::DfsWriteOptions {
                    policy: crate::DfsReplicationPolicy::new(1, 1).unwrap(),
                    replica_candidates: vec![p.clone()],
                    wait_for_commit: true,
                    foreground_replica_repair: false,
                },
                operation,
            );
            unknown_intent(&first)
        },
    )
    .unwrap();
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    let object_id = record.terminal_intent.as_ref().unwrap().object_id.clone();
    runtime.stop_node(&p).unwrap();
    runtime.reopen_node(p.clone()).unwrap();
    let refused = crate::runtime_host::with_daemon_dfs_exact_shard_service(
        runtime.data_dir(&p),
        &runtime.runtime_handle(),
        &config,
        operation,
        |service| {
            service
                .restore_pending_write_for_intent_if_missing(&intent_id, &object_id)
                .expect("the restarted primary restores the open write");
            // The commit is still held: an abort that could abort would.
            service.abort_pending_write(&intent_id)
        },
    )
    .unwrap();
    assert!(
        matches!(&refused, Err(error) if error.is_commit_outcome_unknown()),
        "a restarted primary does not abort a prepared change alone: {refused:?}"
    );
    assert_eq!(
        change(&runtime, &p, &config, operation).status,
        DfsPreparedOperationStatus::Prepared
    );
    drop(hold.lock().unwrap().take());
    let resolved = crate::runtime_host::with_daemon_dfs_exact_shard_service(
        runtime.data_dir(&p),
        &runtime.runtime_handle(),
        &config,
        operation,
        |service| {
            service
                .restore_pending_write_for_intent_if_missing(&intent_id, &object_id)
                .expect("the restarted primary restores the open write");
            service.abort_pending_write(&intent_id)
        },
    )
    .unwrap();
    if let Ok(resolved) = &resolved {
        assert_eq!(resolved.state, crate::DfsWriteIntentState::Committed);
    }
    wait_until("the change is resolved by commit", &runtime, &[&p], || {
        change(&runtime, &p, &config, operation).status == DfsPreparedOperationStatus::Committed
    });
    {
        let service = primary(&runtime);
        assert!(service.lookup_sifs_path(path).unwrap().is_some());
    }
    runtime.close().unwrap();
}

/// A change the primary prepares for `path` that never reaches the member
/// `b` it names a holder: the member-side paths outside the daemon are
/// exercised on it.
fn change_its_named_member_never_received(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    path: &str,
    operation: &str,
    bytes: &[u8],
) -> DfsPreparedOperationRecord {
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    fail_journal_calls(runtime, config, &b);
    let outcome = write_at_authority(runtime, config, path, bytes, options(&[&p, &b]), operation);
    assert!(
        unknown_missing(&outcome).is_some_and(|(_, _, missing)| missing == vec![b.clone()]),
        "{outcome:?}"
    );
    runtime.clear_faults();
    let record = change(runtime, &p, config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    assert!(!holds_content(runtime, &b, &record));
    record
}

/// Negative control `AcknowledgeWithoutContent` on the member path that owns
/// a stopped node's shard copy: the frames become durable and the
/// acknowledgement is refused without the content; content that is not what
/// the change names is not stored; the change's own content is stored and
/// then acknowledged.
#[test]
fn native_standalone_member_refuses_without_content_and_stores_only_named_content() {
    let operation = "single-round-standalone-member";
    let (mut runtime, config) = shard("native-single-round-standalone-member");
    let bytes: &[u8] = b"content a member outside the daemon path is named for";
    let record = change_its_named_member_never_received(
        &runtime,
        &config,
        "/services/single/standalone-member.bin",
        operation,
        bytes,
    );
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let cut = record_from(&runtime, &config, &p);
    let context = crate::DfsMetadataReplicaShardContext {
        namespace_catalog: None,
        local_node_id: b.clone(),
        shard: cut.shard.clone(),
        pending_membership_handoff: None,
        write_set: cut.write_set_state().switched().cloned(),
    };
    let (frames_only, _) = probe_command(&runtime, &config, &b, &record, "frames", true, None);
    let (confirmation_only, _) =
        probe_command(&runtime, &config, &b, &record, "confirmation", false, None);
    let (other_content, _) = probe_command(
        &runtime,
        &config,
        &b,
        &record,
        "other-content",
        false,
        Some(b"bytes the prepared change does not name"),
    );
    let (with_content, confirmation) =
        probe_command(&runtime, &config, &b, &record, "content", false, Some(bytes));
    runtime.stop_node(&b).unwrap();
    let answer = |command: &crate::DfsMetadataJournalBatchCommand| {
        crate::process_cluster_dfs_metadata_journal_batch_with_replica_context_for_test(
            runtime.data_dir(&b),
            &p,
            command.clone(),
            context.clone(),
        )
        .expect("the standalone owner answers")
    };
    let before = crate::metadata_journal::WIRE_FRAME_DECODES.get();
    let refused = answer(&frames_only);
    assert_eq!(
        crate::metadata_journal::WIRE_FRAME_DECODES.get() - before,
        frames_only.batch.journal_frames.len()
    );
    assert_eq!(
        refused.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "{refused:?}"
    );
    assert_eq!(refused.verified_authority_probe_id, None);
    // The frames are durable all the same: an empty confirmation finds the
    // change there and is refused for the content.
    let refused_again = answer(&confirmation_only);
    assert_eq!(
        refused_again.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "{refused_again:?}"
    );
    let mismatched = answer(&other_content);
    assert_eq!(
        mismatched.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "content the change does not name is not stored: {mismatched:?}"
    );
    assert!(!holds_content(&runtime, &b, &record));
    let acknowledged = answer(&with_content);
    assert_eq!(
        acknowledged.result,
        crate::DfsMetadataJournalBatchResult::Applied,
        "{acknowledged:?}"
    );
    assert_eq!(acknowledged.verified_authority_probe_id, confirmation);
    assert!(holds_content(&runtime, &b, &record));
    runtime.reopen_node(b).unwrap();
    runtime.close().unwrap();
}

mod holder_overlap;

/// The same control on the service's own handler of a journal batch, the
/// path a member's service takes outside the daemon's replica operation.
/// That handler accepts an authority probe only with its frames, so the
/// content arrives with them: frames alone are refused, and frames with the
/// content they name are stored and acknowledged.
#[test]
fn native_service_member_refuses_without_content_and_acknowledges_with_it() {
    let (runtime, config) = shard("native-single-round-service-member");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    // Two changes that share no row: each file has its own directory.
    {
        let mut service = primary(&runtime);
        directory(&mut service, "/services/single/refused");
        directory(&mut service, "/services/single/stored");
    }
    for member in &config.replica_node_ids {
        catch_up(&runtime, &config, member);
    }
    let without: &[u8] = b"content the member's service is never sent";
    let refused_record = change_its_named_member_never_received(
        &runtime,
        &config,
        "/services/single/refused/member.bin",
        "single-round-service-member-refused",
        without,
    );
    let current = record_from(&runtime, &config, &p).shard;
    let mut service = crate::runtime_host::open_dfs_runtime_service_on_local_shard_copy(
        runtime.data_dir(&b),
        Some(&runtime.runtime_handle()),
        &current,
    )
    .expect("the member opens its own copy of the shard");
    let (frames_only, _) =
        probe_command(&runtime, &config, &b, &refused_record, "frames", true, None);
    let refused = service
        .handle_metadata_journal_batch(p.clone(), frames_only)
        .expect("the member answers");
    assert!(
        matches!(
            &refused,
            crate::NetworkedDfsServiceEvent::MetadataJournalBatchRejected { reason, .. }
                if reason.contains("does not hold its content")
        ),
        "a named holder without the content acknowledges nothing: {refused:?}"
    );
    assert!(!holds_content(&runtime, &b, &refused_record));
    let with: &[u8] = b"content the member's service is sent with its frames";
    let stored_record = change_its_named_member_never_received(
        &runtime,
        &config,
        "/services/single/stored/member.bin",
        "single-round-service-member-stored",
        with,
    );
    let (with_content, _) =
        probe_command(&runtime, &config, &b, &stored_record, "content", true, Some(with));
    let expected_decodes = with_content.batch.journal_frames.len();
    let before = crate::metadata_journal::WIRE_FRAME_DECODES.get();
    let acknowledged = service
        .handle_metadata_journal_batch(p.clone(), with_content)
        .expect("the member answers");
    assert_eq!(
        crate::metadata_journal::WIRE_FRAME_DECODES.get() - before,
        expected_decodes
    );
    assert!(
        matches!(
            &acknowledged,
            crate::NetworkedDfsServiceEvent::MetadataJournalBatchApplied { .. }
        ),
        "the content arrives with the change: {acknowledged:?}"
    );
    assert!(holds_content(&runtime, &b, &stored_record));
    assert!(!holds_content(&runtime, &b, &refused_record));
    drop(service);
    runtime.close().unwrap();
}

/// A three-member shard on the write-set protocol whose `/services` rule is
/// W of 1 with two desired replicas, with `/services/single` on every member.
fn single_copy_shard(name: &str) -> (DfsTestRuntime, DfsMetadataShardConfig) {
    let (runtime, config) = switched_with_kv_voters(name, Some((1, 2)));
    {
        let mut service = primary(&runtime);
        directory(&mut service, "/services/single");
    }
    for member in &config.replica_node_ids {
        catch_up(&runtime, &config, member);
    }
    (runtime, config)
}

/// The `/services` rule of [`single_copy_shard`] over every member: the write
/// commits with one copy and names one more desired replica.
fn single_copy(config: &DfsMetadataShardConfig) -> crate::DfsWriteOptions {
    crate::DfsWriteOptions {
        policy: crate::DfsReplicationPolicy::new(1, 2).unwrap(),
        replica_candidates: members(config),
        wait_for_commit: true,
        foreground_replica_repair: false,
    }
}

/// The one holder `record` names besides the primary.
fn second_holder(record: &DfsPreparedOperationRecord, p: &NodeId) -> NodeId {
    let (holders, _) = named(record);
    let mut others = holders.into_iter().filter(|holder| holder != p);
    let other = others.next().expect("a second named holder");
    assert_eq!(others.next(), None, "the change names two holders");
    other
}

/// Keep repair from restoring `holder`'s copy while a test looks at what a
/// commit recorded.
fn withhold_repair(runtime: &DfsTestRuntime, p: &NodeId, holder: &NodeId) {
    for route in STAGE_ROUTES
        .into_iter()
        .chain([crate::DFS_DATA_REPAIR_REPLICA_ROUTE])
    {
        runtime.install_fault(FaultRule {
            source: Some(p.clone()),
            target: Some(holder.clone()),
            route: Some(route.into()),
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: FaultAction::BudgetExhausted,
        });
    }
}

/// A member asked for its holder statement acknowledges the prepared change
/// it durably holds whether or not it holds the content, and says which. The
/// same member withholds its acknowledgement from a probe that does not take
/// the statement, whose sender would read it as a content confirmation.
#[test]
fn native_member_asked_for_its_statement_acknowledges_without_the_content() {
    let (runtime, config) = shard("native-single-round-statement");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // The change and its content never reach B: the write stays prepared.
    fail_journal_calls(&runtime, &config, &b);
    let path = "/services/single/statement.bin";
    let operation = "single-round-statement";
    let bytes = b"content the named member is asked about";
    let outcome = write_at_authority(
        &runtime,
        &config,
        path,
        bytes,
        options(&[&p, &b]),
        operation,
    );
    assert!(
        unknown_missing(&outcome).is_some_and(|(_, _, missing)| missing == vec![b.clone()]),
        "{outcome:?}"
    );
    runtime.clear_faults();
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    let ask = |member: &NodeId, label: &str, frames: bool, carried: bool, statement: bool| {
        let (mut command, confirmation) = probe_command(
            &runtime,
            &config,
            member,
            &record,
            label,
            frames,
            carried.then_some(bytes.as_slice()),
        );
        command
            .authority_probe
            .as_mut()
            .expect("an authority probe")
            .holder_statement = statement;
        (ask_member(&runtime, &p, member, &command), confirmation)
    };
    let (lacking, confirmation) = ask(&b, "statement-frames", true, false, true);
    assert_eq!(
        lacking.result,
        crate::DfsMetadataJournalBatchResult::Applied,
        "the member acknowledges the change it holds: {lacking:?}"
    );
    assert!(confirmation.is_some());
    assert_eq!(lacking.verified_authority_probe_id, confirmation);
    assert!(
        lacking.holder_content_missing,
        "and says it lacks the content"
    );
    assert!(!holds_content(&runtime, &b, &record));
    let (repeated, confirmation) = ask(&b, "statement-repeat", false, false, true);
    assert_eq!(
        repeated.result,
        crate::DfsMetadataJournalBatchResult::Applied
    );
    assert_eq!(repeated.verified_authority_probe_id, confirmation);
    assert!(
        repeated.holder_content_missing,
        "a repeated acknowledgement states its holding again"
    );
    let (refused, _) = ask(&b, "statement-not-taken", false, false, false);
    assert_eq!(
        refused.result.rejection_code(),
        Some(crate::DfsMetadataRejectionCode::HolderContentMissing),
        "a sender that takes no statement gets no acknowledgement: {refused:?}"
    );
    assert_eq!(refused.verified_authority_probe_id, None);
    let (holding, confirmation) = ask(&b, "statement-content", false, true, true);
    assert_eq!(
        holding.result,
        crate::DfsMetadataJournalBatchResult::Applied
    );
    assert_eq!(holding.verified_authority_probe_id, confirmation);
    assert!(!holding.holder_content_missing);
    assert!(holds_content(&runtime, &b, &record));
    let (unnamed, confirmation) = ask(&c, "statement-unnamed", false, false, true);
    assert_eq!(
        unnamed.result,
        crate::DfsMetadataJournalBatchResult::Applied
    );
    assert_eq!(unnamed.verified_authority_probe_id, confirmation);
    assert!(
        !unnamed.holder_content_missing,
        "a member the change does not name has nothing to state"
    );
    write(&runtime, &p, path, bytes, options(&[&p, &b]), operation)
        .expect("the retry commits the prepared change");
    runtime.close().unwrap();
}

/// W named holders confirmed and every member acknowledged: a member that
/// acknowledged without the content it is named for does not hold the write
/// back. The commit leaves it out, so it has no receipt and no location, and
/// the primary sends it no content to wait for.
#[test]
fn native_commit_leaves_out_a_member_that_acknowledged_without_the_content() {
    let (mut runtime, config) = shard("native-single-round-left-out");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // The change and its content reach C and never reach B.
    fail_journal_calls(&runtime, &config, &b);
    let path = "/services/single/left-out.bin";
    let operation = "single-round-left-out";
    let bytes = b"content one named member never stored";
    let outcome = write_at_authority(
        &runtime,
        &config,
        path,
        bytes,
        every_node(&[&p, &b, &c]),
        operation,
    );
    assert!(
        unknown_missing(&outcome).is_some_and(|(_, _, missing)| missing == vec![b.clone()]),
        "{outcome:?}"
    );
    let record = change(&runtime, &p, &config, operation);
    assert!(holds_content(&runtime, &c, &record));
    assert!(!holds_content(&runtime, &b, &record));
    // A restarted primary sends the change again without the content.
    runtime.stop_node(&p).unwrap();
    runtime.clear_faults();
    withhold_repair(&runtime, &p, &b);
    runtime.reopen_node(p.clone()).unwrap();
    let stat = write(
        &runtime,
        &p,
        path,
        bytes,
        every_node(&[&p, &b, &c]),
        operation,
    )
    .expect("W named holders confirmed: the write commits without the member's copy");
    let committed = change(&runtime, &p, &config, operation);
    assert_eq!(committed.digest, record.digest);
    assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
    assert_eq!(
        committed
            .committed_entry
            .as_ref()
            .unwrap()
            .unconfirmed_holders,
        vec![b.clone()],
        "the commit record lists the member that said it lacks the content"
    );
    assert!(
        !holds_content(&runtime, &b, &committed),
        "a commit that has W holders waits for no further copy"
    );
    let confirmed = [p.clone(), c.clone()].into_iter().collect::<BTreeSet<_>>();
    let (receipts, object_locations, version_locations) =
        recorded_holders(&runtime, &p, &config, &stat.object_id, &stat.version);
    assert_eq!(receipts, confirmed);
    assert_eq!(object_locations, confirmed);
    assert_eq!(version_locations, confirmed);
    let (read_stat, read_bytes) = read(&runtime, &b, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// A write that commits with one copy names its other desired replica in the
/// same prepared change: a write-set member among them receives the content
/// with the frames and is recorded by the commit, so no transfer and no
/// receipt follow the write.
#[test]
fn native_single_copy_write_reaches_its_second_holder_in_the_same_exchange() {
    let (runtime, config) = single_copy_shard("native-single-round-single-copy");
    let p = config.primary_node_id.clone();
    runtime.checkpoint_rpc_observation_window().unwrap();
    let path = "/services/single/single-copy.bin";
    let operation = "single-round-single-copy";
    let bytes = b"one exchange for a write that needs one copy";
    let stat = write(&runtime, &p, path, bytes, single_copy(&config), operation)
        .expect("the write commits in one exchange");
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let second = second_holder(&record, &p);
    assert!(config.replica_node_ids.contains(&second));
    let (_, planned) = named(&record);
    assert_eq!(planned, [second.clone()].into_iter().collect());
    assert!(
        record
            .committed_entry
            .as_ref()
            .unwrap()
            .unconfirmed_holders
            .is_empty(),
        "the member confirmed with its acknowledgement"
    );
    assert!(holds_content(&runtime, &second, &record));
    for route in STAGE_ROUTES
        .into_iter()
        .chain([crate::DFS_DATA_REPAIR_REPLICA_ROUTE])
    {
        assert_eq!(
            calls(&runtime, &p, &second, &[route]),
            0,
            "the content travels with the prepared change, not on {route}"
        );
    }
    let both = [p.clone(), second.clone()]
        .into_iter()
        .collect::<BTreeSet<_>>();
    let (receipts, object_locations, version_locations) =
        recorded_holders(&runtime, &p, &config, &stat.object_id, &stat.version);
    assert_eq!(receipts, both);
    assert_eq!(object_locations, both);
    assert_eq!(version_locations, both);
    let reader = config
        .replica_node_ids
        .iter()
        .find(|member| **member != second)
        .expect("a member that holds no copy");
    let (read_stat, read_bytes) = read(&runtime, reader, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// A write that commits with one copy does not wait for the copy of a member
/// it names: the member acknowledges the change without the content, and the
/// commit leaves it out.
#[test]
fn native_single_copy_write_commits_without_a_member_that_lacks_the_content() {
    let (mut runtime, config) = single_copy_shard("native-single-round-single-copy-lacking");
    let p = config.primary_node_id.clone();
    // Every member must hold the change; at first it reaches none.
    for member in &config.replica_node_ids {
        fail_journal_calls(&runtime, &config, member);
    }
    let path = "/services/single/single-copy-lacking.bin";
    let operation = "single-round-single-copy-lacking";
    let bytes = b"content a write with one copy does not wait for";
    let outcome = write_at_authority(
        &runtime,
        &config,
        path,
        bytes,
        single_copy(&config),
        operation,
    );
    assert!(
        unknown_missing(&outcome).is_some(),
        "a change its members have not acknowledged stays prepared: {outcome:?}"
    );
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
    let second = second_holder(&record, &p);
    assert!(!holds_content(&runtime, &second, &record));
    // Release journal delivery after shutdown and fence repair before the
    // primary restarts. Recovery can schedule repair as soon as it serves.
    runtime.stop_node(&p).unwrap();
    runtime.clear_faults();
    withhold_repair(&runtime, &p, &second);
    runtime.reopen_node(p.clone()).unwrap();
    let stat = write(&runtime, &p, path, bytes, single_copy(&config), operation)
        .expect("one confirmed holder is enough");
    let committed = change(&runtime, &p, &config, operation);
    assert_eq!(committed.digest, record.digest);
    assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
    assert_eq!(
        committed
            .committed_entry
            .as_ref()
            .unwrap()
            .unconfirmed_holders,
        vec![second.clone()]
    );
    assert!(!holds_content(&runtime, &second, &committed));
    let only = [p.clone()].into_iter().collect::<BTreeSet<_>>();
    let (receipts, object_locations, _) =
        recorded_holders(&runtime, &p, &config, &stat.object_id, &stat.version);
    assert_eq!(receipts, only);
    assert_eq!(object_locations, only);
    let (read_stat, read_bytes) = read(&runtime, &second, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Mixed versions: while one metadata member does not advertise the holder
/// statement, a write that commits with one copy names no holder that has
/// not confirmed. A member that would withhold its acknowledgement for
/// content it lacks cannot hold such a write back.
#[test]
fn native_single_copy_write_names_no_holder_without_the_holder_statement() {
    let (runtime, config) = single_copy_shard("native-single-round-single-copy-mixed");
    let p = config.primary_node_id.clone();
    let c = config.replica_node_ids[1].clone();
    runtime.withhold_holder_statement_capability(&c).unwrap();
    let path = "/services/single/single-copy-mixed.bin";
    let operation = "single-round-single-copy-mixed";
    let bytes = b"content repaired onto its second holder afterwards";
    let stat = write(&runtime, &p, path, bytes, single_copy(&config), operation)
        .expect("the write commits with its primary's copy");
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let (holders, planned) = named(&record);
    assert_eq!(holders, [p.clone()].into_iter().collect());
    assert!(
        planned.is_empty(),
        "the change names only the holder that had confirmed"
    );
    let (read_stat, read_bytes) = read(&runtime, &c, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Mixed versions: a write whose commit needs a second holder keeps the
/// exchange while a metadata member lacks the holder statement. That member
/// is not asked for it and answers for its content with its acknowledgement.
#[test]
fn native_two_copy_write_keeps_the_exchange_without_the_holder_statement() {
    let (runtime, config) = shard("native-single-round-pair-mixed");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    runtime.withhold_holder_statement_capability(&b).unwrap();
    runtime.checkpoint_rpc_observation_window().unwrap();
    let path = "/services/single/pair-mixed.bin";
    let operation = "single-round-pair-mixed";
    let bytes = b"one exchange with a member that states nothing";
    let stat = write(&runtime, &p, path, bytes, options(&[&p, &b]), operation)
        .expect("the write commits in one exchange");
    assert_eq!(calls(&runtime, &p, &b, &STAGE_ROUTES), 0);
    let record = change(&runtime, &p, &config, operation);
    assert_eq!(record.status, DfsPreparedOperationStatus::Committed);
    let (_, planned) = named(&record);
    assert_eq!(planned, [b.clone()].into_iter().collect());
    assert!(holds_content(&runtime, &b, &record));
    let (read_stat, read_bytes) = read(&runtime, &c, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// A replica that repair restores is recorded by the primary alone: its
/// receipt and location are published while no write-set member can be
/// reached for a journal call, and the members learn of them from ordinary
/// replication once they can.
#[test]
fn native_primary_records_a_restored_replica_without_its_write_set() {
    let (runtime, config) = single_copy_shard("native-single-round-recorded-alone");
    let p = config.primary_node_id.clone();
    let b = config.replica_node_ids[0].clone();
    let c = config.replica_node_ids[1].clone();
    // The write names no second holder, and repair restores none yet.
    runtime.withhold_holder_statement_capability(&c).unwrap();
    for member in [&b, &c] {
        withhold_repair(&runtime, &p, member);
    }
    let path = "/services/single/recorded-alone.bin";
    let operation = "single-round-recorded-alone";
    let bytes = b"content whose second copy repair restores";
    let stat = write(&runtime, &p, path, bytes, single_copy(&config), operation)
        .expect("the write commits with its primary's copy");
    let only = [p.clone()].into_iter().collect::<BTreeSet<_>>();
    let (receipts, _, _) = recorded_holders(&runtime, &p, &config, &stat.object_id, &stat.version);
    assert_eq!(receipts, only);
    // Repair may run now, and no member acknowledges anything.
    runtime.clear_faults();
    for member in [&b, &c] {
        fail_journal_calls(&runtime, &config, member);
    }
    wait_until(
        "the primary records the restored replica",
        &runtime,
        &[&p],
        || {
            recorded_holders(&runtime, &p, &config, &stat.object_id, &stat.version)
                .0
                .len()
                == 2
        },
    );
    let (receipts, object_locations, _) =
        recorded_holders(&runtime, &p, &config, &stat.object_id, &stat.version);
    let second = receipts
        .iter()
        .find(|holder| **holder != p)
        .cloned()
        .expect("a second recorded holder");
    assert!(config.replica_node_ids.contains(&second));
    assert_eq!(
        object_locations, receipts,
        "reads are routed to the restored copy"
    );
    // The members hold neither record until replication reaches them.
    runtime.clear_faults();
    wait_until(
        "ordinary replication carries the receipt to the members",
        &runtime,
        &[&b, &c],
        || {
            [&b, &c].into_iter().all(|member| {
                recorded_holders(&runtime, member, &config, &stat.object_id, &stat.version).0
                    == receipts
            })
        },
    );
    let (read_stat, read_bytes) = read(&runtime, &second, path);
    assert_eq!(read_stat.version, stat.version);
    assert_eq!(read_bytes, bytes);
    runtime.close().unwrap();
}

/// Lose the primary after it answered B. Both survivors must still have
/// both hidden prepares, so a published B cannot come from commit replay.
pub(crate) fn check_concurrent_takeover(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    a: &str,
    path: &str,
    version: &str,
) {
    let p = &config.primary_node_id;
    let [b, c] = config.replica_node_ids.as_slice() else {
        unreachable!()
    };
    for node in [b, c] {
        for id in ["write-a", "write-b"] {
            wait_until(
                "member retained the hidden prepare",
                runtime,
                &[node],
                || {
                    changes(runtime, node, config, id)
                        .iter()
                        .any(|held| held.status == DfsPreparedOperationStatus::Prepared)
                },
            );
        }
    }
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (reached, held) = mpsc::channel();
    runtime.install_fault(FaultRule {
        source: None,
        target: None,
        route: None,
        call_id: None,
        origin: None,
        remaining_hits: 32,
        action: FaultAction::PauseAuthorityReply {
            operation_id: crate::metadata_records::recovery_operation_id(a, config.epoch + 1),
            reached,
            gate: gate.clone(),
        },
    });
    let b_prepare = change(runtime, b, config, "write-b");
    let b_gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (b_reached, b_held) = mpsc::channel();
    runtime.install_fault(FaultRule {
        source: None,
        target: None,
        route: None,
        call_id: None,
        origin: None,
        remaining_hits: 32,
        action: FaultAction::PauseAuthorityReply {
            operation_id: crate::metadata_records::recovery_operation_id(
                &b_prepare.operation_id,
                config.epoch + 1,
            ),
            reached: b_reached,
            gate: b_gate.clone(),
        },
    });
    runtime.partition_node(
        p,
        Partition {
            kv: true,
            dfs: true,
        },
    );
    lose(runtime, &[b, c], p);
    let successor = taken_over(runtime, config, p, b, c);
    held.recv_timeout(EVENT_BOUND)
        .expect("A reached its successor's receiver");
    b_held
        .recv_timeout(EVENT_BOUND)
        .expect("B reached its successor's receiver independently");
    // Ask the successor before its own commit, via a surviving caller
    // which never received the old primary's commit. A stale hit or an
    // authoritative absence is a failure even if a retry later succeeds.
    let follower = if &successor == b { c } else { b };
    // The fixture seed can be the lost node. Wait on the surviving
    // caller's own publication for the new record without using that seed.
    let published = runtime.authority_publication(follower).unwrap();
    wait_until("reader observes the successor", runtime, &[b, c], || {
        published
            .borrow()
            .metadata_shards(&config.file_system_id)
            .ok()
            .flatten()
            .is_some_and(|shards| {
                shards.iter().any(|shard| {
                    shard.shard_id == config.shard_id
                        && shard.primary_node_id == successor
                        && shard.epoch > config.epoch
                })
            })
    });
    let (progress, events) = mpsc::channel();
    let blocked = progress.clone();
    let guard = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        runtime.data_dir(&successor),
        Arc::new(move |point, command, _| {
            if matches!(point, crate::runtime_host::DaemonDfsPreDispatchTestPoint::InlineWriteClaimPending)
                && command.is_some_and(|command| matches!(&command.routed_message.message,
                    crate::DfsNetworkMessage::NamespaceRequest(ns)
                    if matches!(&ns.operation, crate::DfsNamespaceOperation::LookupPath {..}
                        | crate::DfsNamespaceOperation::LookupPaths {..} | crate::DfsNamespaceOperation::MetadataQuery {..})))
            {
                let _ = blocked.send(None);
            }
            Ok(())
        }),
    );
    let mut reader = runtime.client(follower).unwrap();
    reader.set_transport_operation_deadline(Some(Instant::now() + EVENT_BOUND));
    let name = path.to_owned();
    let observation = std::thread::spawn(move || {
        let answer = reader.posix_read_file_distributed(&name);
        let _ = progress.send(Some(format!("{answer:?}")));
        answer
    });
    let response = events
        .recv_timeout(EVENT_BOUND)
        .expect("read reached successor");
    assert!(
        response.is_none(),
        "early read before recovering B: {response:?}"
    );
    drop(guard);
    release(&b_gate);
    assert_eq!(observation.join().unwrap().unwrap(), vec![2; 4096]);
    wait_until(
        "successor commits B while A lacks its answer",
        runtime,
        &[b, c],
        || {
            changes(runtime, &successor, config, "write-b")
                .iter()
                .any(|held| held.status == DfsPreparedOperationStatus::Committed)
        },
    );
    assert!(
        !changes(runtime, &successor, config, "write-a")
            .iter()
            .any(|held| held.status == DfsPreparedOperationStatus::Committed)
    );
    let committed = changes(runtime, &successor, config, "write-b")
        .into_iter()
        .find(|r| r.status == DfsPreparedOperationStatus::Committed)
        .unwrap();
    let completion = committed.completed_request_completion.as_ref().unwrap();
    assert!(crate::posix::owner_write::proves_completion(
        &committed, completion
    ));
    let mut wrong = (*committed.payload).clone();
    let Some(crate::DfsPreparedMetadataEffect::ResolvePreparedOperation { digest, .. }) =
        wrong.metadata_effects.last_mut()
    else {
        panic!("missing predecessor")
    };
    digest.payload_digest.push('0');
    assert!(!crate::posix::owner_write::proves_completion(
        &wrong, completion
    ));
    let (stat, bytes) = read(runtime, b, path);
    assert_eq!(stat.version.to_string(), version);
    assert_eq!(bytes, vec![2; 4096]);
    release(&gate);
    wait_until(
        "successor resolves A after release",
        runtime,
        &[b, c],
        || {
            changes(runtime, &successor, config, "write-a")
                .iter()
                .any(|held| held.status == DfsPreparedOperationStatus::Committed)
        },
    );
}

pub(crate) fn hold_concurrent_commit(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    operation_id: String,
) -> Arc<tokio::sync::Semaphore> {
    let [b, c] = config.replica_node_ids.as_slice() else {
        unreachable!()
    };
    keep_with_paths(runtime, config, &[b, c]);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    for member in [b, c] {
        runtime.install_fault(FaultRule {
            source: Some(config.primary_node_id.clone()),
            target: Some(member.clone()),
            route: None,
            call_id: None,
            origin: Some(RpcOrigin::RegisteredHost),
            remaining_hits: 32,
            action: FaultAction::PauseExactWriteCommitPublication {
                operation_id: operation_id.clone(),
                gate: gate.clone(),
                captured: Default::default(),
            },
        });
    }
    gate
}

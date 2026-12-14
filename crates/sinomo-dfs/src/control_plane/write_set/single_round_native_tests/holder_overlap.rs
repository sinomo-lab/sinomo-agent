use super::*;

/// Stop the replica process after just one of the two durable operations.
/// Its retry opens the same journal and content store under the original id.
#[test]
fn native_holder_prepare_crash_between_flushes() {
    use crate::single_round::{HOLDER_SYNC_HOOK, HolderSyncPoint};
    use sinomo_core::local::SinomoDataDir;
    use std::process::{Command, Stdio};

    const CHILD: &str = "SINOMO_TEST_SINGLE_ROUND_CRASH_INPUT";
    const MODE: &str = "SINOMO_TEST_SINGLE_ROUND_CRASH_SIDE";

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Input {
        data: std::path::PathBuf,
        shard: DfsMetadataShardConfig,
        write_set: Option<crate::DfsMetadataShardWriteSet>,
        member: NodeId,
        command: crate::DfsMetadataJournalBatchCommand,
    }
    impl Input {
        fn deliver(
            &self,
            command: crate::DfsMetadataJournalBatchCommand,
        ) -> crate::DfsMetadataJournalBatchResponse {
            crate::process_cluster_dfs_metadata_journal_batch_with_replica_context_for_test(
                &SinomoDataDir::new(self.data.clone()),
                &self.shard.primary_node_id,
                command,
                crate::DfsMetadataReplicaShardContext {
                    namespace_catalog: None,
                    local_node_id: self.member.clone(),
                    shard: self.shard.clone(),
                    pending_membership_handoff: None,
                    write_set: self.write_set.clone(),
                },
            )
            .unwrap()
        }
    }
    if let Some(input) = std::env::var_os(CHILD) {
        let input: Input = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
        HOLDER_SYNC_HOOK.set(Some(|point| {
            let content_first = std::env::var(MODE).unwrap() == "content";
            match (content_first, point) {
                (true, HolderSyncPoint::BeforeJournal)
                | (false, HolderSyncPoint::BeforeContent) => loop {
                    std::thread::park();
                },
                (true, HolderSyncPoint::AfterContent) | (false, HolderSyncPoint::AfterJournal) => {
                    std::process::exit(73)
                }
                _ => {}
            }
        }));
        panic!(
            "replica returned without exercising the fresh overlap: {:?}",
            input.deliver(input.command.clone())
        );
    }

    for (side, pair) in [
        ("content", false),
        ("journal", false),
        ("content", true),
        ("journal", true),
        ("same-object", true),
    ] {
        let label = format!("native-holder-prepare-crash-{side}-{pair}");
        let (mut runtime, config) = shard(&label);
        let primary = &config.primary_node_id;
        let member = &config.replica_node_ids[0];
        let path = "/services/single/crash.bin";
        let bytes = b"one exact write across both crash windows";
        // Leave a real earlier write prepared at this member. Its commit
        // travels in the same suffix as the next preparation.
        let prior_path = if side == "same-object" {
            path
        } else {
            "/services/single/prior.bin"
        };
        if pair {
            runtime.install_fault(FaultRule {
                source: Some(primary.clone()),
                target: Some(member.clone()),
                route: None,
                call_id: None,
                origin: None,
                remaining_hits: 32,
                action: FaultAction::PauseWriteCommitCarriage {
                    gate: Arc::new(tokio::sync::Semaphore::new(0)),
                    captured: Arc::new(Mutex::new(Vec::new())),
                },
            });
            write(
                &runtime,
                primary,
                prior_path,
                b"prior content",
                options(&[primary, member]),
                "prior-write",
            )
            .unwrap();
        }
        // Keep both the background and foreground faults installed through
        // shutdown so no catch-up can advance the member between observations.
        fail_journal_calls(&runtime, &config, member);
        let outcome = write_at_authority(
            &runtime,
            &config,
            path,
            bytes,
            options(&[primary, member]),
            &label,
        );
        assert!(
            unknown_missing(&outcome)
                .is_some_and(|(_, _, missing)| missing == vec![member.clone()]),
            "{outcome:?}"
        );
        let record = change(&runtime, primary, &config, &label);
        assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
        let cut = record_from(&runtime, &config, primary);
        runtime.stop_node(member).unwrap();
        runtime.clear_faults();
        assert!(!holds_content(&runtime, member, &record));
        let (command, confirmation) = probe_command(
            &runtime,
            &config,
            member,
            &record,
            &label,
            true,
            Some(bytes),
        );
        let cut_epoch = cut.shard.epoch;
        let mut input = Input {
            data: runtime.data_dir(member).root(),
            write_set: cut.write_set_state().switched().cloned(),
            shard: cut.shard,
            member: member.clone(),
            command,
        };
        // Align to the predecessor of the exact suffix being tested.
        let batch = &mut input.command.batch;
        let count = if pair { 2 } else { 1 };
        assert!(
            batch.journal_frames.len() >= count,
            "missing suffix for {label}"
        );
        let suffix = batch
            .journal_frames
            .split_off(batch.journal_frames.len() - count);
        assert_eq!(
            suffix.last().unwrap().sequence,
            record.digest.prepare_sequence
        );
        if pair {
            let prior = change(&runtime, primary, &config, "prior-write");
            assert_eq!(prior.status, DfsPreparedOperationStatus::Committed);
            assert_eq!(suffix[0].sequence, prior.digest.prepare_sequence + 1);
            let previous = prepared_write_holders(&prior.payload).unwrap();
            let next = prepared_write_holders(&record.payload).unwrap();
            assert_eq!(previous.object_id == next.object_id, side == "same-object");
        }
        if let Some(last) = batch.journal_frames.last() {
            let older = crate::DfsMetadataJournalFrameBatch {
                shard_id: batch.shard_id.clone(),
                next_after_sequence: last.sequence,
                journal_frames: std::mem::take(&mut batch.journal_frames),
            };
            let replay = crate::metadata_replication::dfs_metadata_durable_journal_batch_command(
                primary,
                member,
                &config.file_system_id,
                cut_epoch,
                older,
                false,
            );
            assert_eq!(
                input.deliver(replay).result,
                crate::DfsMetadataJournalBatchResult::Applied
            );
        }
        input.command.batch.journal_frames = suffix;
        // A mismatched target must not start either durable operation.
        let mut wrong = input.command.clone();
        let prefix = &mut wrong.authority_probe.as_mut().unwrap().prepared_prefix;
        let last = prefix.digest.pop().unwrap();
        prefix.digest.push(if last == '0' { '1' } else { '0' });
        let refused = input.deliver(wrong);
        assert_ne!(
            refused.result,
            crate::DfsMetadataJournalBatchResult::Applied
        );
        assert!(refused.verified_authority_probe_id.is_none());
        assert!(!holds_content(&runtime, member, &record));
        if side == "same-object" {
            // The leading commit publishes the overwrite's own base. Both
            // frames are fresh, but the member must take the serial path.
            let saved = HOLDER_SYNC_HOOK.replace(Some(|_| panic!("overlapped a dependent commit")));
            let ack = input.deliver(input.command.clone());
            HOLDER_SYNC_HOOK.set(saved);
            assert_eq!(ack.result, crate::DfsMetadataJournalBatchResult::Applied);
            assert_eq!(ack.verified_authority_probe_id, confirmation);
            assert!(!ack.holder_content_missing);
            assert!(holds_content(&runtime, member, &record));
            runtime.reopen_node(member.clone()).unwrap();
            runtime.close().unwrap();
            continue;
        }
        let dir = sinomo_testdir::TestDir::new(&label);
        let input_path = dir.path().join("input.json");
        std::fs::write(&input_path, serde_json::to_vec(&input).unwrap()).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "control_plane::write_set::single_round_native_tests::holder_overlap::native_holder_prepare_crash_between_flushes", "--nocapture"])
            .env(CHILD, &input_path).env(MODE, side)
            .stdout(Stdio::null()).spawn().unwrap();
        let deadline = Instant::now() + EVENT_BOUND;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("replica missed the {side}-first crash boundary");
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(status.code(), Some(73));
        assert_eq!(holds_content(&runtime, member, &record), side == "content");
        let mut ask = input.command.clone();
        ask.batch.journal_frames.clear();
        let probe = ask.authority_probe.as_mut().unwrap();
        probe.holder_content = None;
        probe.holder_statement = true;
        let before_retry = input.deliver(ask);
        if side == "journal" {
            assert_eq!(
                before_retry.result,
                crate::DfsMetadataJournalBatchResult::Applied
            );
            assert!(before_retry.holder_content_missing);
            // Incorrect carried bytes cannot turn the journal witness into a content receipt.
            let mut bad = input.command.clone();
            let probe = bad.authority_probe.as_mut().unwrap();
            probe.holder_statement = true;
            probe.holder_content.as_mut().unwrap().bytes = bytes::Bytes::from_static(b"wrong");
            let bad = input.deliver(bad);
            assert_eq!(bad.result, crate::DfsMetadataJournalBatchResult::Applied);
            assert!(bad.holder_content_missing);
        } else {
            assert_ne!(
                before_retry.result,
                crate::DfsMetadataJournalBatchResult::Applied
            );
            assert!(before_retry.verified_authority_probe_id.is_none());
            crate::metadata_journal::fail_replayed_frame_append_after_segments_for_test(1);
            let failed = input.deliver(input.command.clone());
            assert_ne!(failed.result, crate::DfsMetadataJournalBatchResult::Applied);
            assert!(failed.verified_authority_probe_id.is_none());
        }
        // At least one frame is now durable, even after an injected append
        // failure. Exact retries must not launch a fresh overlap.
        let saved = HOLDER_SYNC_HOOK.replace(Some(|_| panic!("overlapped a repeated frame")));
        for _ in 0..2 {
            let ack = input.deliver(input.command.clone());
            assert_eq!(ack.result, crate::DfsMetadataJournalBatchResult::Applied);
            assert_eq!(ack.verified_authority_probe_id, confirmation);
            assert!(!ack.holder_content_missing);
        }
        HOLDER_SYNC_HOOK.set(saved);
        assert!(holds_content(&runtime, member, &record));
        runtime.reopen_node(member.clone()).unwrap();
        let stat = write(
            &runtime,
            primary,
            path,
            bytes,
            options(&[primary, member]),
            &label,
        )
        .unwrap();
        let committed = change(&runtime, primary, &config, &label);
        assert_eq!(committed.digest, record.digest);
        assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
        let (read_stat, data) = read(&runtime, member, path);
        assert_eq!(stat.version, read_stat.version);
        assert_eq!(data, bytes);
        if pair {
            assert_eq!(read(&runtime, member, prior_path).1, b"prior content");
        }
        runtime.close().unwrap();
    }
}

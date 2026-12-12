use super::*;

fn copy_files(source: &std::path::Path, target: &std::path::Path) {
    std::fs::create_dir_all(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let destination = target.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_files(&entry.path(), &destination);
        } else {
            assert!(entry.file_type().unwrap().is_file());
            let bytes = std::fs::read(entry.path()).unwrap();
            std::fs::write(&destination, &bytes).unwrap();
            assert_eq!(std::fs::read(destination).unwrap(), bytes);
        }
    }
}

fn copy_native_shard(
    runtime: &DfsTestRuntime,
    config: &DfsMetadataShardConfig,
    target: &std::path::Path,
) {
    let shard = DfsMetadataShardId::new(&config.shard_id);
    let source =
        crate::local_dfs_metadata_shard_path(runtime.data_dir(&config.primary_node_id), &shard);
    let original = LocalSobjMetadataBackend::open_for_inspection(shard, &source).unwrap();
    let _custody = original.metadata_write_lock().unwrap();
    copy_files(&source, target);
}

fn uncheckpointed_copy(name: &str) -> (sinomo_testdir::TestDir, LocalSobjMetadataBackend) {
    let (runtime, mut service, config) = native_case(name, 1);
    directory(&mut service, "/services/checkpoint");
    for n in 0..32 {
        service
            .posix_write_file(
                &format!("/services/checkpoint/file-{n}"),
                b"actual native content",
                crate::DfsWriteOptions::replicated_eventual(vec![service.node_id().clone()]),
            )
            .unwrap();
    }
    let shard = DfsMetadataShardId::new(&config.shard_id);
    let copy = sinomo_testdir::TestDir::new(&format!("{name}-copy"));
    copy_native_shard(&runtime, &config, copy.path());
    drop(service);
    runtime.close().unwrap();
    let mut backend = LocalSobjMetadataBackend::open_for_inspection(shard, copy.path()).unwrap();
    assert_eq!(backend.try_materialize_resident_journal().unwrap(), Some(0));
    assert!(backend.read_snapshot_cache.lock().unwrap().is_none());
    (copy, backend)
}

fn start_checkpoint(backend: &LocalSobjMetadataBackend) {
    // Force a real fold of this disposable native cut at the test threshold.
    crate::metadata_table_apply::schedule_metadata_table_checkpoint_if_needed(
        &backend.root,
        &backend.tables,
        backend.table_log_offset.saturating_sub(1),
        backend.table_log_offset,
        Some(&backend.read_snapshot_cache),
    )
    .unwrap();
}

fn checkpoint_copy(name: &str) -> (sinomo_testdir::TestDir, LocalSobjMetadataBackend) {
    let (copy, backend) = uncheckpointed_copy(name);
    let before = metadata_table_storage_generation(copy.path()).unwrap();
    start_checkpoint(&backend);
    crate::metadata_table_apply::wait_for_metadata_table_checkpoint_workers_for_test(copy.path());
    {
        let cache = backend.read_snapshot_cache.lock().unwrap();
        let cache = cache.as_ref().unwrap();
        assert_eq!(&*cache.tables, &backend.tables);
        assert_eq!(cache.prefix_proof, backend.prefix_proof);
        assert_ne!(cache.storage_generation, before);
        assert_eq!(
            cache.storage_generation,
            metadata_table_storage_generation(copy.path()).unwrap()
        );
    }
    (copy, backend)
}

#[test]
fn native_checkpoint_hands_its_exact_image_to_the_existing_resident_reader() {
    let (_root, mut backend) = checkpoint_copy("native-checkpoint-reader-image");
    let expected = backend.tables.clone();
    let image = Arc::downgrade(
        &backend
            .read_snapshot_cache
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .tables,
    );
    reset_metadata_durable_table_reloads();
    assert_eq!(backend.try_materialize_resident_journal().unwrap(), Some(0));
    assert_eq!(backend.tables, expected);
    assert!(backend.read_snapshot_cache.lock().unwrap().is_none());
    assert!(
        image.upgrade().is_none(),
        "adoption must consume the unpinned image"
    );
    assert_eq!(
        metadata_durable_table_reloads(),
        0,
        "the installed checkpoint image was already decoded and validated by its actual producer"
    );
}

#[test]
fn pinned_checkpoint_image_outlives_its_backend_until_the_last_reader_drops() {
    let (_root, backend) = checkpoint_copy("native-checkpoint-last-reader");
    let slot = Arc::downgrade(&backend.read_snapshot_cache);
    let DfsMetadataTablesSnapshot::Shared {
        tables,
        prefix_proof,
        ..
    } = backend.current_tables_snapshot().unwrap()
    else {
        panic!("expected the worker's published cut");
    };
    let image = Arc::downgrade(&tables);
    assert_eq!(prefix_proof, backend.prefix_proof);
    drop(backend);
    assert!(
        slot.upgrade().is_none(),
        "the finished worker must release the slot"
    );
    assert_eq!(Arc::strong_count(&tables), 1);
    drop(tables);
    assert!(image.upgrade().is_none());
}

#[test]
fn native_checkpoint_image_cannot_cover_a_later_corrupt_physical_source() {
    let (root, mut backend) = checkpoint_copy("native-checkpoint-reader-corrupt-source");
    {
        let _custody = backend.metadata_write_lock().unwrap();
        let path = metadata_table_snapshot_path(root.path());
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
    }
    assert!(backend.try_materialize_resident_journal().is_err());
}

#[test]
fn native_checkpoint_reader_arriving_at_rename_gets_the_workers_image() {
    use std::sync::{TryLockError, mpsc};
    use std::time::Duration;

    let (root, backend) = uncheckpointed_copy("native-reader-at-checkpoint-rename");
    let cache = Arc::clone(&backend.read_snapshot_cache);
    let rotating_cache = Arc::clone(&cache);
    let (send_rotating, rotating) = mpsc::channel();
    let (installed, at_rename) = mpsc::sync_channel(0);
    let (reader_entering, proceed) = mpsc::sync_channel(0);
    let mut hooks = crate::metadata_table_store::CHECKPOINT_RENAME_HOOKS
        .lock()
        .unwrap();
    hooks.insert(
        crate::metadata_table_store::metadata_table_checkpoint_log_path(root.path()),
        Box::new(move || {
            send_rotating
                .send(matches!(
                    rotating_cache.try_lock(),
                    Err(TryLockError::WouldBlock)
                ))
                .unwrap();
        }),
    );
    hooks.insert(
        metadata_table_snapshot_path(root.path()),
        Box::new(move || {
            let publishing = matches!(cache.try_lock(), Err(TryLockError::WouldBlock));
            installed.send(publishing).unwrap();
            proceed.recv_timeout(Duration::from_secs(10)).unwrap();
        }),
    );
    drop(hooks);
    start_checkpoint(&backend);
    let publishing = at_rename.recv_timeout(Duration::from_secs(10)).unwrap();
    reader_entering.send(()).unwrap();
    let view = backend.current_tables_snapshot().unwrap();
    crate::metadata_table_apply::wait_for_metadata_table_checkpoint_workers_for_test(root.path());
    assert!(publishing, "snapshot rename must own the cache handoff");
    assert!(
        rotating.recv_timeout(Duration::from_secs(10)).unwrap(),
        "rotating the active log must own the cache handoff"
    );
    let DfsMetadataTablesSnapshot::Shared {
        tables,
        prefix_proof,
        ..
    } = view
    else {
        panic!("the resident reader predates the replacement snapshot");
    };
    let slot = backend.read_snapshot_cache.lock().unwrap();
    let published = slot.as_ref().unwrap();
    assert!(Arc::ptr_eq(&tables, &published.tables));
    assert_eq!(prefix_proof, backend.prefix_proof);
    assert_eq!(*tables, backend.tables);
}

#[test]
fn slow_cold_reader_preserves_a_checkpoint_published_during_decode() {
    let (root, backend) = uncheckpointed_copy("native-checkpoint-during-reader-decode");
    let cache = Arc::clone(&backend.read_snapshot_cache);
    let expected = backend.prefix_proof.clone();
    {
        let _custody = backend.metadata_write_lock().unwrap();
        assert!(
            crate::metadata_table_store::rotate_metadata_table_log_for_checkpoint(root.path(), 0)
                .unwrap()
        );
    }
    let published = Arc::new(Mutex::new(None));
    let captured = Arc::clone(&published);
    let worker_cache = Arc::clone(&cache);
    crate::metadata_table_store::install_metadata_table_generation_open_hook(
        crate::metadata_table_store::metadata_table_checkpoint_log_path(root.path()),
        move || {
            start_checkpoint(&backend);
            crate::metadata_table_apply::wait_for_metadata_table_checkpoint_workers_for_test(
                &backend.root,
            );
            *captured.lock().unwrap() = worker_cache
                .lock()
                .unwrap()
                .as_ref()
                .map(|entry| Arc::clone(&entry.tables));
        },
    );
    let empty = DfsMetadataTables::default();
    let view = crate::metadata_read_snapshot::pin_current_tables_snapshot(
        root.path(),
        &empty,
        0,
        0,
        &None,
        &None,
        &None,
        &cache,
    )
    .unwrap();
    let image = published.lock().unwrap().take().unwrap();
    let DfsMetadataTablesSnapshot::Shared { tables, .. } = view else {
        panic!("the cold reader has no resident cut to borrow");
    };
    assert!(
        Arc::ptr_eq(&tables, &image),
        "a retry must reuse the worker's image"
    );
    let slot = cache.lock().unwrap();
    let current = slot
        .as_ref()
        .expect("late reader kept the installed checkpoint");
    assert!(Arc::ptr_eq(&current.tables, &image));
    assert_eq!(current.prefix_proof, expected);
}

#[cfg(unix)]
#[test]
fn native_private_interval_reopens_before_background_snapshot_install() {
    let (runtime, client, config) =
        current_native_metadata_service("native-private-checkpoint-reopen", 3, "/services")
            .unwrap();
    drop(client);
    let primary = &config.primary_node_id;
    runtime
        .apply_placement_policy(
            primary,
            "/services",
            crate::DfsPlacementScope::Subtree,
            crate::DfsPlacementPolicy::new(sinomo_core::DfsObjectPolicy::ReplicatedEventual, 2, 3)
                .unwrap(),
        )
        .unwrap();
    let browser = crate::DfsBrowserBackend::for_component_data_dir(
        Arc::new(runtime.data_dir(primary).clone()),
        &runtime.runtime_handle(),
    )
    .unwrap();
    let shard = DfsMetadataShardId::new(&config.shard_id);
    let live_root = crate::local_dfs_metadata_shard_path(runtime.data_dir(primary), &shard);
    let log = crate::metadata_table_store::metadata_table_path(&live_root);
    let log_len = || match std::fs::metadata(&log) {
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("inspect materialized log: {error}"),
    };
    let mut previous = log_len();
    let mut batches = 0;
    for value in 0..96 {
        browser
            .write_file(crate::DaemonDfsBrowserWriteFileRequest {
                path: format!("/services/checkpoint-private-{value}.bin"),
                bytes: vec![value; 4096],
            })
            .unwrap();
        let current = log_len();
        if current > previous {
            batches += 1;
        }
        previous = current;
    }
    assert!(
        batches >= 2,
        "publish intermediate cuts before the full checkpoint"
    );
    let root = sinomo_testdir::TestDir::new("private-checkpoint-copy");
    copy_native_shard(&runtime, &config, root.path());
    drop(browser);
    runtime.close().unwrap();
    let mut backend = LocalSobjMetadataBackend::open_for_inspection(shard, root.path()).unwrap();
    assert!(
        backend.buffered_projection.bytes > 0,
        "native WAL has an authored private interval"
    );
    for value in 0..96 {
        let object = backend
            .get_object_by_path(
                &config.file_system_id,
                &format!("/services/checkpoint-private-{value}.bin"),
            )
            .unwrap()
            .expect("published batches and the private suffix survive reopen");
        assert_eq!(
            object.content_hash,
            Some(crate::content_hash(&vec![value; 4096]))
        );
    }
    let expected = backend.tables.clone();
    let prefix = backend.prefix_proof.clone();
    let interrupted = sinomo_testdir::TestDir::new("rotated-private-cut");

    {
        let _custody = backend.metadata_write_lock().unwrap();
        let before = metadata_table_snapshot_fingerprint(root.path()).unwrap();
        backend.schedule_private_projection_checkpoint().unwrap();
        assert_eq!(backend.buffered_projection.bytes, 0);
        assert_eq!(backend.table_log_offset, 0);
        assert_eq!(
            before,
            metadata_table_snapshot_fingerprint(root.path()).unwrap()
        );
        assert!(
            crate::metadata_table_store::metadata_table_checkpoint_log_path(root.path()).is_file()
        );
        assert!(backend.begin_authored_projection().unwrap().is_none());
        // This copy contains the last installed snapshot, the rotated interval,
        // the empty active suffix and the real journal. No worker has installed.
        copy_files(root.path(), interrupted.path());
    }
    crate::metadata_table_apply::wait_for_metadata_table_checkpoint_workers_for_test(root.path());
    let recovered =
        LocalSobjMetadataBackend::new(backend.shard_id.clone(), interrupted.path()).unwrap();
    assert_eq!(recovered.tables, expected);
    assert_eq!(recovered.prefix_proof, prefix);
    crate::metadata_table_apply::wait_for_metadata_table_checkpoint_workers_for_test(
        interrupted.path(),
    );
    let reopened =
        LocalSobjMetadataBackend::open_for_inspection(backend.shard_id.clone(), root.path())
            .unwrap();
    assert_eq!(reopened.tables, expected);
    assert_eq!(reopened.prefix_proof, prefix);
}

#[test]
fn native_replica_reuses_only_the_validated_predecessor_and_durable_frame() {
    let (runtime, mut service, config) = native_case("native-validated-replica", 3);
    let shard = DfsMetadataShardId::new(&config.shard_id);
    let primary = &config.primary_node_id;
    let member = &config.replica_node_ids[0];
    runtime
        .wait_published_configuration_current(member)
        .unwrap();
    let context = runtime
        .with_main_maintenance_service(member, |reader| {
            reader.retained_metadata_replica_context(&config.file_system_id, &shard)
        })
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(context.shard, config);
    let source = crate::local_dfs_metadata_shard_path(runtime.data_dir(primary), &shard);
    let reader = LocalSobjMetadataBackend::open_for_inspection(shard.clone(), &source).unwrap();
    directory(&mut service, "/services/validated");
    let live = sinomo_testdir::TestDir::new("validated-live");
    let replaced = sinomo_testdir::TestDir::new("validated-replaced");
    let restart = sinomo_testdir::TestDir::new("validated-restart");
    for root in [&live, &replaced, &restart] {
        copy_native_shard(&runtime, &config, root.path());
    }
    let open = |root: &Path| LocalSobjMetadataBackend::new(shard.clone(), root).unwrap();
    let mut receiver = open(live.path());
    let mut changed = open(replaced.path());
    let mut cold = open(restart.path());
    let before = receiver.metadata_prefix_proof().unwrap();
    let stat = service
        .posix_write_file(
            "/services/validated/file",
            b"one checked transition",
            crate::DfsWriteOptions::replicated_eventual(vec![primary.clone()]),
        )
        .unwrap();
    let backend = service.metadata_backend().unwrap();
    let batch = backend
        .journal_batch_for_shard_since_limited(
            &shard,
            before.journal_sequence,
            64,
            crate::DEFAULT_METADATA_JOURNAL_BATCH_BYTE_LIMIT,
        )
        .unwrap()
        .unwrap();
    let digest = batch
        .entries
        .iter()
        .find_map(|entry| match &entry.mutation {
            DfsMetadataMutation::PrepareOperationV7 { record, .. }
                if record.terminal_intent.as_ref().is_some_and(|intent| {
                    intent.object_id == stat.object_id && intent.target_version == stat.version
                }) =>
            {
                Some(record.digest.clone())
            }
            _ => None,
        })
        .expect("the original content prepare");
    let frames =
        crate::metadata_replication::prepare_dfs_metadata_journal_frame_batch(backend, &batch)
            .unwrap();
    let mut commit = None;
    for (entry, frame) in batch.entries.iter().zip(frames.journal_frames) {
        let is_prepare = entry.sequence == digest.prepare_sequence;
        let is_commit = matches!(&entry.mutation,
            DfsMetadataMutation::CommitPreparedOperationV7 { digest: published, .. } if published == &digest);
        let target = is_prepare || is_commit;
        let command = crate::metadata_replication::dfs_metadata_durable_journal_batch_command(
            primary,
            member,
            &config.file_system_id,
            config.epoch,
            crate::DfsMetadataJournalFrameBatch {
                shard_id: shard.clone(),
                next_after_sequence: frame.sequence,
                journal_frames: vec![frame],
            },
            false,
        );
        for replica in [&mut receiver, &mut changed, &mut cold] {
            let old = replica.metadata_prefix_proof().unwrap();
            let tables = replica.tables.clone();
            let response =
                crate::process_dfs_metadata_journal_batch(replica, Some(&context), command.clone());
            assert_eq!(
                response.result,
                crate::DfsMetadataJournalBatchResult::Applied
            );
            assert_eq!(response.applied_entries, 1);
            assert_eq!(replica.metadata_prefix_proof().unwrap(), old);
            assert_eq!(
                replica.tables, tables,
                "ingest must leave the published cut intact"
            );
            if target {
                assert!(
                    replica.validated_replica.is_some(),
                    "missing plan for frame {}",
                    entry.sequence
                );
            }
        }
        crate::metadata_records::reset_prepared_payload_digest_count();
        assert_eq!(
            receiver.try_materialize_resident_journal().unwrap(),
            Some(1)
        );
        if target {
            assert_eq!(
                crate::metadata_records::prepared_payload_digest_count(),
                0,
                "the exact live transition must not revalidate the prepared body"
            );
        }
        assert!(receiver.validated_replica.is_none());
        assert_eq!(
            receiver.try_materialize_resident_journal().unwrap(),
            Some(0)
        );

        // A physically new checkpoint, even at the same cut, requires checked replay.
        let path = metadata_table_snapshot_path(replaced.path());
        let new = path.with_extension("replacement");
        fs::copy(&path, &new).unwrap();
        fs::rename(&new, &path).unwrap();
        crate::metadata_records::reset_prepared_payload_digest_count();
        assert_eq!(changed.try_materialize_resident_journal().unwrap(), Some(1));
        if target {
            assert!(crate::metadata_records::prepared_payload_digest_count() > 0);
        }
        drop(cold);
        cold = open(restart.path());
        assert_eq!(receiver.tables, cold.tables);
        assert_eq!(receiver.tables, changed.tables);
        assert_eq!(
            receiver.metadata_prefix_proof().unwrap(),
            cold.metadata_prefix_proof().unwrap()
        );
        assert_eq!(
            receiver.metadata_prefix_proof().unwrap(),
            changed.metadata_prefix_proof().unwrap()
        );
        if is_prepare {
            assert!(!receiver.tables.objects.contains_key(&stat.object_id));
        }
        if is_commit {
            commit = Some(command);
            break;
        }
    }
    assert_eq!(
        receiver.tables.objects[&stat.object_id].version,
        stat.version
    );
    let retry = crate::process_dfs_metadata_journal_batch(
        &mut receiver,
        Some(&context),
        commit.expect("the matching commit"),
    );
    assert_eq!(retry.result, crate::DfsMetadataJournalBatchResult::Applied);
    assert_eq!(retry.applied_entries, 0);
    assert!(receiver.validated_replica.is_none());
    drop((service, reader));
    runtime.close().unwrap();
}

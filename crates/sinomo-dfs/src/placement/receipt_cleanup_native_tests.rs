//! Final-receipt placement cleanup through the native repair worker and journal.

use super::native_policy_tests::native_current_policy_fixture_with_nodes;
use super::*;
use crate::DfsMetadataBackend;

#[test]
fn final_placement_receipt_withdraws_both_old_slots_without_another_scan() {
    native_last_receipt_cleanup(false);
}

#[test]
fn interrupted_final_receipt_cleanup_reopens_the_original_grouped_prepare() {
    native_last_receipt_cleanup(true);
}

fn native_last_receipt_cleanup(interrupt: bool) {
    use crate::runtime_host::DaemonDfsPreDispatchTestPoint;
    use crate::{DfsMetadataShardId, DfsPreparedMetadataEffect, DfsPreparedOperationStatus};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    let label = if interrupt {
        "placement-grouped-cleanup-reopen"
    } else {
        "placement-grouped-cleanup"
    };
    let (mut runtime, service, object, observed) =
        native_current_policy_fixture_with_nodes(label, 5);
    let primary = service.node_id().clone();
    let config = &observed.accepted_config;
    let shard = crate::select_metadata_shard_config_for_path(
        &object.file_system_id,
        &runtime.metadata_shards().unwrap(),
        &object.path,
    )
    .unwrap()
    .unwrap();
    let shard_id = DfsMetadataShardId::new(shard.shard_id);
    let store = runtime.node_metadata(&primary).unwrap();
    let original = store
        .get_version(&object.object_id, &object.version)
        .unwrap()
        .unwrap();
    let original_nodes = original
        .content_durability
        .as_ref()
        .unwrap()
        .desired_replica_node_ids
        .clone();
    drop(service);
    drop(store);
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    loop {
        let progress = runtime
            .repair_executor_progress(&primary)
            .unwrap_or_default();
        let store = runtime.node_metadata(&primary).unwrap();
        if store
            .receipts_for_version(&object.object_id, &object.version)
            .unwrap()
            .len()
            == 3
        {
            break;
        }
        assert!(runtime.wait_for_repair_executor_progress(&primary, progress, deadline));
    }

    let obsolete = original_nodes
        .iter()
        .filter(|node| **node != primary)
        .take(2)
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(obsolete.len(), 2);
    let candidates = observed
        .candidate_snapshot
        .iter()
        .filter(|ad| !obsolete.contains(&ad.node_id))
        .cloned()
        .collect::<Vec<_>>();
    let desired = candidates
        .iter()
        .map(|ad| ad.node_id.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(desired.len(), 3);
    let job = crate::control_plane::build_adaptive_placement_reconciliation_job(
        sinomo_core::Id::generate().to_string(),
        config,
        object.path.clone(),
        DfsPlacementScope::SelfOnly,
        BTreeSet::new(),
        candidates,
        observed.placement_snapshot.clone().unwrap(),
        crate::DfsAdaptivePlacementBudget::default(),
        0,
        dfs_now_unix_nanos(),
    )
    .unwrap();
    let intent_id = format!(
        "placement:{}:{}:{}",
        job.job_id, object.object_id, object.version
    );
    let root = crate::local_dfs_metadata_shard_path(runtime.data_dir(&primary), &shard_id);
    let captured = Arc::new(Mutex::new(None));
    let captured_by_hook = Arc::clone(&captured);
    let first_visit = AtomicBool::new(true);
    let test_id = intent_id.clone();
    let test_object = object.object_id.clone();
    // Force a real remote permit holder to overlap a returned repair. The
    // reply finds the permit held and hands its attempt back, holding nothing:
    // a second client can still read this shard, and the release's
    // publication runs the repair whose reply records the receipt.
    let (arm, start_holder) = std::sync::mpsc::sync_channel(1);
    let (armed, holder_ready) = std::sync::mpsc::sync_channel(1);
    let holder_ready = Mutex::new(holder_ready);
    let (notify, waiting) = std::sync::mpsc::sync_channel(1);
    let first_reply = AtomicBool::new(true);
    let contender = (!interrupt).then(|| {
        let remote = obsolete.first().unwrap();
        let mut holder = runtime.client(remote).unwrap();
        let mut reader = runtime.client(remote).unwrap();
        let file_system = job.file_system_id.clone();
        let job_id = job.job_id.clone();
        let path = object.path.clone();
        let id = object.object_id.clone();
        std::thread::spawn(move || {
            let timeout = sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
            start_holder
                .recv_timeout(timeout)
                .expect("first managed repair reply");
            let deadline = Instant::now() + timeout;
            holder.set_transport_operation_deadline(Some(deadline));
            let (_, _, mut permit) = holder
                .acquire_authoritative_placement_reconciliation_for_path(
                    &file_system,
                    &job_id,
                    &path,
                )
                .unwrap()
                .expect("active placement permit");
            armed.send(()).unwrap();
            waiting
                .recv_timeout(timeout)
                .expect("repair reply encountered held permit");
            reader.set_transport_operation_deadline(Some(deadline));
            let lookup = reader.posix_stat_distributed(&path);
            holder
                .release_placement_authority_permit(&mut permit)
                .unwrap();
            assert_eq!(lookup.unwrap().object_id, id);
        })
    });
    let hook = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        runtime.data_dir(&primary),
        Arc::new(move |point, command, _| {
            if !interrupt && command.is_some_and(|command| matches!(
                &command.routed_message.message, crate::DfsNetworkMessage::RepairReplicaResponse(reply)
                if reply.intent_id == test_id
            )) {
                match point {
                    DaemonDfsPreDispatchTestPoint::PlacementPermitQuorum { releasing: false }
                        if first_reply.swap(false, Ordering::SeqCst) => {
                            arm.send(()).unwrap();
                            holder_ready.lock().unwrap().recv_timeout(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT).unwrap();
                        }
                    DaemonDfsPreDispatchTestPoint::ReceiptPermitHeld => { let _ = notify.try_send(()); }
                    _ => {}
                }
            }
            match point {
                DaemonDfsPreDispatchTestPoint::BeforeLocalPlacementIntentPublication { intent_id, .. }
                    if intent_id == test_id && !first_visit.swap(false, Ordering::SeqCst) => {
                    // Only the first scan visit may mutate. The real receipt worker
                    // must independently reach the grouped publication.
                    return Err(DfsError::Cancelled { operation: "test holds placement verification visit" });
                }
                DaemonDfsPreDispatchTestPoint::BeforeMetadataEffectPrepare { payload }
                    if payload.metadata_effects.iter().any(|e| matches!(e, DfsPreparedMetadataEffect::WithdrawReceipt { withdrawal } if withdrawal.object_id == test_object)) => {
                    let mut cut = captured_by_hook.lock().unwrap();
                    if cut.is_none() {
                        let hold = interrupt.then(|| crate::metadata_backend::prepared_operation::hold_prepared_commit(
                            std::slice::from_ref(&root), &payload.operation_id,
                        ));
                        *cut = Some((payload.operation_id.clone(), hold));
                    }
                }
                _ => {}
            }
            Ok(())
        }),
    );
    let control = runtime.shared_control_plane().unwrap();
    assert!(control.with_client(|kv| {
        DfsControlPlaneStore::new(kv.as_mut())
            .compare_and_put_placement_update(config, config, &job)
            .unwrap()
            .is_some()
    }));
    // The real executor dispatches the missing copies. The hook only refuses
    // later scan visits and (in the interruption case) holds the writer's commit.
    let deadline = Instant::now()
        + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT
        + Duration::from_nanos(crate::transfer::repair_retry_delay_nanos_for_ticks(
            crate::transfer::repair_retry_delay_ticks(1),
        ));
    let record = loop {
        let id = captured.lock().unwrap().as_ref().map(|(id, _)| id.clone());
        if let Some(id) = id
            && let Some(record) = runtime
                .node_metadata(&primary)
                .unwrap()
                .prepared_operation_record(&id)
                .unwrap()
            && (interrupt || record.status == DfsPreparedOperationStatus::Committed)
        {
            break record;
        }
        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .min(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT);
        assert!(
            !remaining.is_zero(),
            "no grouped withdrawal from the receipt worker"
        );
        runtime
            .maintenance_tick(&config.owner_node_id, remaining)
            .unwrap();
        if primary != config.owner_node_id {
            runtime.maintenance_tick(&primary, remaining).unwrap();
        }
    };
    let removed = record
        .metadata_effects
        .iter()
        .filter_map(|e| match e {
            DfsPreparedMetadataEffect::WithdrawReceipt { withdrawal } => {
                Some(withdrawal.replica_node_id.clone())
            }
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(removed, obsolete);
    let read_locations = || {
        runtime
            .node_metadata(&primary)
            .unwrap()
            .get_object(&object.object_id)
            .unwrap()
            .unwrap()
            .current_locations
            .into_iter()
            .collect::<BTreeSet<_>>()
    };
    if interrupt {
        assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
        assert_eq!(
            read_locations(),
            desired.union(&obsolete).cloned().collect()
        );
        for node in &desired {
            let receipt = runtime
                .node_metadata(&primary)
                .unwrap()
                .get_receipt_on_shard(&shard_id, &object.object_id, &object.version, node)
                .unwrap()
                .expect("each desired receipt is already durable before the withdrawal commit");
            assert_eq!(receipt.content_hash, object.content_hash);
        }
        // A pin added after the service was opened must protect that slot on
        // the next cleanup plan, even before its pin snapshot is refreshed.
        let planner = runtime.metadata_primary_service(&object.path).unwrap();
        let backend = planner.metadata_backend().unwrap();
        let head = backend.get_object(&object.object_id).unwrap().unwrap();
        let pin = obsolete.first().unwrap();
        crate::add_local_dfs_pin(
            crate::default_dfs_pin_root(runtime.data_dir(&primary)),
            crate::DfsPinAddRequest {
                file_system_id: object.file_system_id.clone(),
                path: object.path.clone(),
                object_id: Some(object.object_id.clone()),
                pinned_by_node_id: pin.clone(),
                mode: crate::DfsPinMode::Content,
                created_at: time::OffsetDateTime::now_utc(),
            },
        )
        .unwrap();
        assert_eq!(
            planner
                .obsolete_confirmed_placement_locations(backend, &shard_id, &head, &intent_id)
                .unwrap(),
            obsolete
                .iter()
                .filter(|n| *n != pin)
                .cloned()
                .collect::<Vec<_>>()
        );
        assert!(
            crate::remove_local_dfs_pin(
                crate::default_dfs_pin_root(runtime.data_dir(&primary)),
                &object.file_system_id,
                &object.path,
                Some(pin),
                Some(&crate::DfsPinMode::Content)
            )
            .unwrap()
        );
        drop(planner);
        runtime.stop_node(&primary).unwrap();
    }
    drop(hook);
    if let Some(contender) = contender {
        contender.join().unwrap();
    }
    drop(captured.lock().unwrap().take());
    if interrupt {
        runtime.reopen_node(primary.clone()).unwrap();
        let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
        loop {
            let actual = runtime
                .node_metadata(&primary)
                .unwrap()
                .prepared_operation_record(&record.operation_id)
                .unwrap()
                .unwrap();
            assert_eq!(actual.digest, record.digest);
            if actual.status == DfsPreparedOperationStatus::Committed {
                break;
            }
            let remaining = deadline
                .saturating_duration_since(Instant::now())
                .min(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT);
            assert!(
                !remaining.is_zero(),
                "original withdrawal prepare did not recover"
            );
            runtime.maintenance_tick(&primary, remaining).unwrap();
        }
    }
    let store = runtime.node_metadata(&primary).unwrap();
    let current = store.get_object(&object.object_id).unwrap().unwrap();
    assert_eq!(
        (current.version, current.content_hash),
        (object.version.clone(), object.content_hash.clone())
    );
    assert_eq!(
        current
            .current_locations
            .into_iter()
            .collect::<BTreeSet<_>>(),
        desired
    );
    for node in obsolete {
        assert_eq!(
            store
                .receipt_slot_generation(&object.object_id, &object.version, &node)
                .unwrap(),
            1
        );
        assert!(
            store
                .get_receipt_on_shard(&shard_id, &object.object_id, &object.version, &node)
                .unwrap()
                .is_none()
        );
    }
    drop(store);
    runtime.close().unwrap();
}

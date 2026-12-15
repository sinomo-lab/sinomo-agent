use super::*;
use crate::DfsPreparedOperationStatus;
use crate::inline_preparation::{AFTER_GROUP_SYNC, AFTER_INLINE_FANOUT};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;

#[test]
fn grouped_inline_overwrites_sync_one_commit_and_the_next_prepare_then_replay_both() {
    grouped_overwrites("grouped-inline", Interrupt::None);
}

#[test]
fn grouped_inline_retries_the_same_hidden_prepare_after_losing_the_second_invocation() {
    grouped_overwrites("grouped-inline-lost", Interrupt::AfterSync);
}

#[test]
fn grouped_inline_drops_a_departed_successor_before_accepting_the_pair() {
    grouped_overwrites("grouped-inline-dropped", Interrupt::BeforeSync);
}

#[test]
fn grouped_inline_skips_a_successor_reserved_after_planning() {
    grouped_overwrites("grouped-inline-reserved", Interrupt::SourceReserved);
}

#[test]
fn concurrent_inline_b_publishes_before_held_a() {
    grouped_overwrites("inline-held-a", Interrupt::HoldA);
}

#[test]
fn concurrent_inline_each_requires_its_own_answer() {
    grouped_overwrites("inline-held-both", Interrupt::HoldBoth);
}

#[test]
fn concurrent_inline_simultaneous_overwrites_finish_in_reverse_order() {
    grouped_overwrites("inline-simultaneous", Interrupt::Simultaneous);
}

#[test]
fn concurrent_inline_departure_preserves_the_original_prepare() {
    grouped_overwrites("inline-departure", Interrupt::Depart);
}

#[test]
fn concurrent_inline_outside_holder_confirms_each_overwrite() {
    grouped_overwrites("inline-outside", Interrupt::Outside);
}

#[test]
fn concurrent_inline_a_below_w_does_not_block_b() {
    grouped_overwrites("inline-below-w", Interrupt::BelowW);
}

#[test]
fn concurrent_inline_w_one_still_needs_metadata() {
    grouped_overwrites("inline-w-one", Interrupt::WOne);
}

#[test]
fn concurrent_inline_restart_replays_b_and_resolves_the_original_a() {
    grouped_overwrites("inline-restart", Interrupt::Restart);
}

#[test]
fn concurrent_inline_takeover_recovers_b_while_a_is_held() {
    grouped_overwrites("inline-takeover", Interrupt::Takeover);
}

#[test]
fn concurrent_inline_delayed_first_delivery_reprobes_the_original_under_a_later_prefix() {
    grouped_overwrites("inline-delivery", Interrupt::Delivery);
}

#[test]
fn concurrent_inline_excludes_multiple_names_for_one_inode_and_syncs_the_updated_target() {
    grouped_overwrites("inline-aliases", Interrupt::Aliases);
}

#[test]
fn concurrent_inline_conflicts_wait_without_blocking_unrelated_work() {
    grouped_overwrites("inline-conflicts", Interrupt::Conflicts);
}

#[test]
fn concurrent_inline_reprobes_after_an_ordinary_publisher_pass() {
    grouped_overwrites("inline-catch-up", Interrupt::CatchUp);
}

#[test]
fn concurrent_inline_direct_silence_allows_an_exact_routed_answer() {
    grouped_overwrites("inline-hedge", Interrupt::Hedge);
}

#[test]
fn concurrent_inline_losing_both_reply_routes_releases_the_lane_on_retry() {
    grouped_overwrites("inline-lost-round", Interrupt::LostRound);
}

#[test]
fn concurrent_inline_stalled_direct_transfer_completes_over_the_routed_path() {
    grouped_overwrites("inline-stalled-upload", Interrupt::Stalled);
}

#[test]
fn concurrent_inline_same_epoch_recovery_of_a_departed_caller_does_not_block_b() {
    grouped_overwrites("inline-orphan", Interrupt::Recovery);
}

#[test]
fn concurrent_inline_budget_exhaustion_preserves_the_durable_prepare() {
    grouped_overwrites("inline-expiry", Interrupt::Budget);
}

#[test]
fn concurrent_inline_two_ready_prepares_share_a_flush_and_publish_separately() {
    grouped_overwrites("inline-two-ready", Interrupt::ReadyPair);
}

#[test]
fn concurrent_inline_pairs_an_older_commit_after_an_intervening_publication() {
    grouped_overwrites("inline-handoff", Interrupt::Handoff);
}

#[test]
fn concurrent_inline_stages_only_content_until_a_commit_releases_a_position() {
    grouped_overwrites("inline-staged", Interrupt::Staged);
}

#[test]
fn concurrent_inline_skips_a_ready_prepare_if_a_move_reserved_its_source() {
    grouped_overwrites("inline-ready-reserved", Interrupt::ReadyReserved);
}

#[test]
fn concurrent_inline_lost_committed_replies_replay_the_same_results() {
    grouped_overwrites("inline-lost-replies", Interrupt::Replies);
}

#[test]
fn concurrent_inline_reconfirms_a_required_holder_after_write_set_shrink() {
    grouped_overwrites("inline-generation", Interrupt::Generation);
}

#[test]
fn concurrent_inline_optional_holder_is_not_an_acknowledgement_barrier() {
    grouped_overwrites("inline-optional", Interrupt::Optional);
}

#[test]
fn concurrent_inline_w_one_releases_the_lane_with_an_outside_holder() {
    grouped_overwrites("inline-optional-one", Interrupt::OptionalOne);
}

#[test]
fn concurrent_inline_late_repair_does_not_replicate_a_held_overwrite() {
    grouped_overwrites("inline-late-repair", Interrupt::LateRepair);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Interrupt {
    None,
    BeforeSync,
    AfterSync,
    SourceReserved,
    HoldA,
    HoldBoth,
    Simultaneous,
    Depart,
    Outside,
    BelowW,
    WOne,
    Restart,
    Takeover,
    Delivery,
    Conflicts,
    Aliases,
    Hedge,
    CatchUp,
    LostRound,
    Stalled,
    Budget,
    Recovery,
    ReadyPair,
    Handoff,
    Staged,
    ReadyReserved,
    Replies,
    Optional,
    OptionalOne,
    LateRepair,
    Generation,
}

fn grouped_overwrites(name: &str, interrupt: Interrupt) {
    const A: &str = "/services/grouped-inline-a";
    const B: &str = "/services/grouped-inline-b";
    const C: &str = "/services/grouped-inline-c";
    let staged = interrupt == Interrupt::Staged;
    let handoff = staged || interrupt == Interrupt::Handoff;
    let (native, owner, shard) = if interrupt == Interrupt::Takeover {
        crate::test_support::current_native_metadata_service_with_kv_voters(name, 3, A)
    } else {
        crate::test_support::current_native_metadata_service(name, 3, A)
    }
    .unwrap();
    drop(owner);
    let concurrent = !matches!(
        interrupt,
        Interrupt::None | Interrupt::BeforeSync | Interrupt::AfterSync | Interrupt::SourceReserved
    );
    let (mut native, shard) = if concurrent {
        let (native, shard) = crate::control_plane::switch_services(native, shard, Some((2, 3)));
        crate::control_plane::raise_n(&native, &shard, 2);
        (native, shard)
    } else {
        (native, shard)
    };
    let primary = &shard.primary_node_id;
    let caller = &shard.replica_node_ids[0];
    let outside = matches!(interrupt, Interrupt::Outside | Interrupt::BelowW);
    let optional = matches!(
        interrupt,
        Interrupt::Optional | Interrupt::OptionalOne | Interrupt::LateRepair
    );
    let w_one = matches!(
        interrupt,
        Interrupt::WOne | Interrupt::OptionalOne | Interrupt::LateRepair
    );
    if outside || optional {
        crate::control_plane::shrink(&native, &shard, caller, 2);
    }
    let mut placement = crate::DfsPlacementPolicy::new(
        sinomo_core::DfsObjectPolicy::ReplicatedEventual,
        if w_one { 1 } else { 2 },
        if outside || matches!(interrupt, Interrupt::Generation | Interrupt::Stalled) || w_one {
            2
        } else {
            3
        },
    )
    .unwrap();
    placement.required_node_ids.push(primary.clone());
    if outside || optional || interrupt == Interrupt::Generation {
        placement.required_node_ids.push(caller.clone());
    } else if interrupt == Interrupt::Stalled {
        placement
            .required_node_ids
            .push(shard.replica_node_ids[1].clone());
    }
    for path in [A, B].into_iter().chain(handoff.then_some(C)) {
        let job = native
            .apply_placement_policy(
                primary,
                path,
                crate::DfsPlacementScope::SelfOnly,
                placement.clone(),
            )
            .unwrap();
        // This test needs a stable placement cut across both plans.
        let finished = native
            .wait_placement_job_finished(
                &native.root_shard().unwrap().primary_node_id,
                &job,
                sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
            )
            .unwrap();
        assert_eq!(
            finished.state,
            crate::DfsPlacementReconciliationState::Completed,
            "{finished:?}"
        );
    }
    native.wait_published_configuration_current(caller).unwrap();
    let mut client = native.client(caller).unwrap();
    let late = (interrupt == Interrupt::LateRepair).then(|| {
        // Force the optional copy to come from a real background repair.
        // Pause the returned receipt before Main admits it.
        let pause = deferred_work_test::install(native.data_dir(primary)).unwrap();
        native.install_fault(crate::test_runtime::FaultRule {
            source: Some(primary.clone()),
            target: Some(caller.clone()),
            route: Some(crate::DFS_DATA_STAGE_BLOB_ROUTE.into()),
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: crate::test_runtime::FaultAction::TransientRouteFailureBeforeDispatch,
        });
        pause
    });
    let mut create = |path: &str| {
        client
            .try_route_browser_write(path, path.as_bytes(), None)
            .unwrap()
            .unwrap()
    };
    let base_a = create(A);
    let late = late.map(|pause| {
        native.clear_faults();
        let capture = pause
            .wait(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
            .unwrap();
        let crate::DfsNetworkMessage::RepairReplicaResponse(response) =
            capture.command.routed_message.message
        else {
            unreachable!()
        };
        assert_eq!(response.object_id.as_str(), base_a.object_id);
        assert_eq!(response.version.as_str(), base_a.version);
        assert_eq!(&response.replica_node_id, caller);
        assert!(matches!(
            response.result,
            crate::DfsBlobTransferResult::Durable { .. }
                | crate::DfsBlobTransferResult::Committed { .. }
        ));
        (
            pause,
            capture.command.request_id,
            (
                response.object_id,
                response.version,
                response.replica_node_id,
            ),
        )
    });
    let base_b = create(B);
    let base_c = handoff.then(|| create(C));
    assert_ne!(base_a.object_id, base_b.object_id);
    native
        .wait_published_configuration_current(primary)
        .unwrap();
    let mut command = |rpc: &str, id: &str, path: &str, byte: u8, frame| {
        let (request, _) = client
            .prepare_routed_namespace_request(
                id,
                shard.file_system_id.clone(),
                primary,
                crate::DfsNamespaceOperation::WriteFile {
                    path: path.into(),
                    bytes: crate::protocol::DfsOwnerWriteContent::Inline(vec![byte; 4096].into()),
                    expected: None,
                },
                false,
                false,
            )
            .unwrap();
        crate::DfsMessageCommand {
            request_id: rpc.into(),
            routed_message: crate::routes::build_dfs_routed_message(
                caller,
                primary,
                frame,
                frame,
                crate::DfsNetworkMessage::NamespaceRequest(request),
            ),
        }
    };
    let first = command("a", "write-a", A, 1, 1);
    let second = command("b", "write-b", B, 2, 2);
    let replay_a = command("retry-a", "write-a", A, 1, 3);
    let replay_b = command("retry-b", "write-b", B, 2, 4);
    let recover_b = command("recover-b", "write-b", B, 2, 5);
    let third = command("c", "write-c", if handoff { C } else { B }, 3, 6);
    let replay_c = handoff.then(|| command("retry-c", "write-c", C, 3, 9));
    let changed = command("changed-a", "write-a", A, 8, 7);
    let same = command("same", "same-file", A, 4, 8);
    let runtime = native.runtime_handle();
    let data = native.data_dir(primary);
    let scheduler = daemon_dfs_mutation_scheduler(data).unwrap();
    if !concurrent {
        scheduler.concurrent_inline.store(false, Ordering::Release);
    }
    let scope = dfs_message_execution_scope(&first);
    assert!(matches!(scope, DfsMessageExecutionScope::ExactShard { .. }));
    assert_eq!(dfs_message_execution_scope(&second), scope);
    // Recovery may legitimately finish a hidden prepare after its caller
    // leaves. Hold only B's terminal publication until the intermediate
    // state has been inspected, then release it for exact-ID recovery.
    let hold = (interrupt == Interrupt::AfterSync).then(|| {
        let id = crate::DfsObjectId::new(&base_b.object_id).unwrap();
        let intent = crate::intent::stable_write_intent_id(caller, &id, "write-b");
        crate::metadata_backend::prepared_operation::hold_prepared_commit(
            &[crate::local_dfs_metadata_shard_path(
                data,
                &crate::DfsMetadataShardId::new(shard.shard_id.clone()),
            )],
            &format!("write:{intent}"),
        )
    });
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    let rpc = |message: &crate::DfsMessageCommand| {
        native.rpc_result_future(
            caller,
            primary,
            sinomo_core::network::ObjectRpcCall::value(
                crate::dfs_message_rpc_request(message).unwrap(),
            ),
            deadline.saturating_duration_since(Instant::now()),
        )
    };
    let receipt = |response: Result<sinomo_core::network::ObjectRpcResult, String>, id: &str| {
        let response = response.unwrap_or_else(|error| panic!("{id} failed ({error})"));
        let reply: crate::DfsMessageResponse = runtime
            .block_on(response.into_materialized_value_response(64 * 1024))
            .unwrap()
            .decode_body()
            .unwrap();
        let answer = reply
            .outbound_messages
            .into_iter()
            .find_map(|m| match m.message {
                crate::DfsNetworkMessage::NamespaceResponse(answer) => Some(answer),
                _ => None,
            })
            .unwrap_or_else(|| panic!("{id} had no namespace reply"));
        assert_eq!(answer.request_id, id);
        if reply.request_id == "b" {
            // The live operation owns a normal foreground publication.
            // Recovery of an abandoned prepare is exercised separately.
            assert!(answer.committed_work.publish_metadata);
            assert!(answer.committed_work.semantic_changes);
            assert!(!answer.committed_work.repair_maintenance);
        }
        assert_eq!(
            answer.result,
            crate::DfsNamespaceResult::Applied,
            "{answer:?}"
        );
        let Some(crate::DfsPosixCoordinationResult::FileWritten(receipt)) =
            answer.posix_coordination_result
        else {
            panic!("{id} had no committed receipt")
        };
        receipt
    };
    let reserve_b = || {
        use crate::source_adoption::{DfsReservationAddress, DfsSourceFamilyCapture};
        let object = crate::DfsObjectId::new(&base_b.object_id).unwrap();
        let mut destination = native
            .node_metadata(primary)
            .unwrap()
            .get_object(&object)
            .unwrap()
            .unwrap();
        destination.path = "/users/grouped-inline-b".into();
        destination.version = crate::DfsVersion::generate();
        let capture = DfsSourceFamilyCapture {
            address: DfsReservationAddress {
                file_system_id: shard.file_system_id.clone(),
                source_shard_id: crate::DfsMetadataShardId::new(&shard.shard_id),
                phase_id: "grouped-inline-move".into(),
            },
            coordinator_shard_id: crate::DfsMetadataShardId::new(&shard.shard_id),
            coordinator_job_id: "move-b".into(),
            binding_digest: "move-b-binding".into(),
            object_id: object,
            source_path: B.into(),
            target_shard_id: crate::DfsMetadataShardId::new("users"),
            transfer_id: crate::protocol::cross_shard_pin_transfer_id(&destination, B).unwrap(),
            destination,
        };
        crate::runtime_host::with_daemon_dfs_exact_shard_service(
            data,
            &runtime,
            &shard,
            "reserve-b",
            |service| {
                let view = service
                    .capture_source_family_reservation(&shard, &capture)
                    .unwrap();
                view.row.expect("B has a bound source reservation")
            },
        )
        .unwrap()
    };
    let release_b = |row: &crate::DfsNamespaceJobRecord| {
        // The local coordinator cancels and settles its reservation in
        // one publication. A remote step can only give back a claim.
        let mut cancelled = row.source_family_reservation().unwrap().clone();
        assert_eq!(
            cancelled.state,
            crate::DfsSourceFamilyReservationState::Bound
        );
        cancelled.state = crate::DfsSourceFamilyReservationState::Released {
            outcome: crate::DfsSourceFamilyReservationOutcome::Cancelled,
        };
        let released = row.with_source_family_reservation(cancelled);
        crate::runtime_host::with_daemon_dfs_exact_shard_service(
            data,
            &runtime,
            &shard,
            "release-b",
            |service| {
                service
                    .publish_metadata_effects_on_shard(
                        crate::DfsPreparedOperationScope {
                            file_system_id: shard.file_system_id.clone(),
                            shard_id: crate::DfsMetadataShardId::new(&shard.shard_id),
                            owner_epoch: shard.epoch,
                            operation_id: "cancel-move-b".into(),
                        },
                        Vec::new(),
                        Vec::new(),
                        vec![
                            released.source_family_reservation_settlement().unwrap(),
                            crate::DfsPreparedMetadataEffect::PutNamespaceJob { job: released },
                        ],
                    )
                    .unwrap();
            },
        )
        .unwrap();
    };
    if concurrent {
        assert!(scheduler.concurrent_inline_enabled());
        if interrupt == Interrupt::Aliases {
            let alias = "/services/alias";
            client.posix_hardlink(A, alias).unwrap();
            let before = client.posix_stat_distributed(alias).unwrap();
            assert_eq!(before.link_count, 2);
            assert_eq!(before.object_id.as_str(), base_a.object_id);
            let (started, observed) = mpsc::channel();
            let hook = install_daemon_dfs_pre_dispatch_test_hook(
                data,
                Arc::new(move |point, _, _| {
                    if matches!(
                        point,
                        DaemonDfsPreDispatchTestPoint::BeforeInlineContentPersistence
                    ) {
                        let _ = started.send(());
                    }
                    Ok(())
                }),
            );
            // The alias requires normal path resolution. A write through
            // the canonical name must also see the shared inode.
            assert!(
                client
                    .try_route_browser_write(alias, b"alias", None)
                    .unwrap()
                    .is_none()
            );
            let result = client
                .try_route_browser_write(A, b"ordinary", None)
                .unwrap()
                .unwrap();
            assert_eq!(result.object_id, base_a.object_id);
            assert!(observed.try_recv().is_err());
            drop(hook);
            assert_eq!(
                client.posix_read_file_distributed(alias).unwrap(),
                b"ordinary"
            );
            let file = client
                .posix_sync_file(alias, crate::DfsPosixSyncKind::File)
                .unwrap();
            assert_eq!(file.target.object_id, before.object_id);
            assert_eq!(file.target.version.as_str(), result.version);
            assert_eq!(Some(file.target.content_hash), result.content_hash);
            let parent = client.posix_stat_distributed("/services").unwrap();
            let directory = client.posix_sync_directory("/services").unwrap();
            assert_eq!(directory.target.object_id, parent.object_id);
            assert_eq!(directory.target.version, parent.version);
            client.posix_unlink(alias).unwrap();
            let unlinked = client.posix_sync_directory("/services").unwrap();
            assert_ne!(unlinked.target.version, directory.target.version);
            assert_eq!(client.posix_stat_distributed(A).unwrap().link_count, 1);

            // Removing the canonical name promotes the remaining link.
            // The parent's new generation must be syncable in this case too.
            let remaining = "/services/remaining";
            client.posix_hardlink(A, remaining).unwrap();
            let linked = client.posix_sync_directory("/services").unwrap();
            client.posix_unlink(A).unwrap();
            let promoted = client.posix_sync_directory("/services").unwrap();
            assert_ne!(promoted.target.version, linked.target.version);
            assert_eq!(
                client.posix_read_file_distributed(remaining).unwrap(),
                b"ordinary"
            );
            drop((client, scheduler));
            native.close().unwrap();
            return;
        }
        let member = if interrupt == Interrupt::BelowW {
            caller
        } else {
            &shard.replica_node_ids[1]
        };
        let hold_reply = |object: &str, request: &str| {
            let object = crate::DfsObjectId::new(object).unwrap();
            let intent = crate::intent::stable_write_intent_id(caller, &object, request);
            let operation_id = format!("write:{intent}");
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let (reached, observed) = mpsc::channel();
            native.install_fault(crate::test_runtime::FaultRule {
                source: Some(primary.clone()),
                target: Some(member.clone()),
                route: match interrupt {
                    Interrupt::BelowW => Some(crate::DFS_DATA_STAGE_BLOB_ROUTE.into()),
                    Interrupt::Hedge => Some(crate::DFS_METADATA_JOURNAL_BATCH_ROUTE.into()),
                    _ => None,
                },
                call_id: None,
                origin: None,
                remaining_hits: 32,
                action: crate::test_runtime::FaultAction::PauseAuthorityReply {
                    operation_id: operation_id.clone(),
                    reached,
                    gate: gate.clone(),
                },
            });
            (gate, observed, operation_id)
        };
        let commit_gate = (interrupt == Interrupt::Takeover).then(|| {
            let object = crate::DfsObjectId::new(&base_b.object_id).unwrap();
            let intent = crate::intent::stable_write_intent_id(caller, &object, "write-b");
            crate::control_plane::hold_concurrent_commit(&native, &shard, format!("write:{intent}"))
        });
        let (mut gate_a, mut held_a, op_a) = hold_reply(&base_a.object_id, "write-a");
        let mut outside_gate = (optional || interrupt == Interrupt::Generation).then(|| {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let (reached, observed) = mpsc::channel();
            native.install_fault(crate::test_runtime::FaultRule {
                source: Some(primary.clone()),
                target: Some(caller.clone()),
                route: Some(crate::DFS_DATA_STAGE_BLOB_ROUTE.into()),
                call_id: None,
                origin: None,
                remaining_hits: 32,
                action: crate::test_runtime::FaultAction::PauseAuthorityReply {
                    operation_id: op_a.clone(),
                    reached,
                    gate: gate.clone(),
                },
            });
            (gate, observed)
        });
        let mut before_delivery = matches!(
            interrupt,
            Interrupt::Delivery | Interrupt::Stalled | Interrupt::CatchUp
        )
        .then(|| {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let (reached, observed) = mpsc::channel();
            native.install_fault(crate::test_runtime::FaultRule {
                source: Some(primary.clone()),
                target: Some(member.clone()),
                route: (interrupt == Interrupt::Stalled)
                    .then(|| crate::DFS_METADATA_JOURNAL_BATCH_ROUTE.into()),
                call_id: None,
                origin: None,
                remaining_hits: 32,
                action: crate::test_runtime::FaultAction::PauseAuthorityDelivery {
                    operation_id: op_a.clone(),
                    reached,
                    gate: gate.clone(),
                },
            });
            (gate, observed)
        });
        let hold_b = (handoff
            || matches!(interrupt, Interrupt::HoldBoth | Interrupt::Simultaneous))
        .then(|| hold_reply(&base_b.object_id, "write-b"));
        let pending = |id: &str| {
            let store = native.node_metadata(primary).unwrap();
            let record = store.prepared_operation_record(id).unwrap().unwrap();
            assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
            record.digest.prepare_sequence
        };
        // For simultaneous arrival, hold both after content persistence.
        // Neither writer may need the other one's peer send to get here.
        let (stored, ready) = mpsc::channel();
        let (release, start) = mpsc::channel();
        let (release_second, start_second) = mpsc::channel();
        let start = Mutex::new(start);
        let start_second = Mutex::new(start_second);
        let ready_pair = matches!(interrupt, Interrupt::ReadyPair | Interrupt::ReadyReserved);
        let barrier = (interrupt == Interrupt::Simultaneous || ready_pair).then(|| {
            install_daemon_dfs_pre_dispatch_test_hook(
                data,
                Arc::new(move |point, cmd, _| {
                    if matches!(
                        point,
                        DaemonDfsPreDispatchTestPoint::AfterInlineContentPersistence
                    ) && let Some(id @ ("a" | "b")) = cmd.map(|c| c.request_id.as_str())
                    {
                        let start = if id == "b" { &start_second } else { &start };
                        stored.send(id.to_owned()).unwrap();
                        start
                            .lock()
                            .unwrap()
                            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                            .unwrap();
                    }
                    Ok(())
                }),
            )
        });
        let cuts = (handoff || interrupt == Interrupt::ReadyPair).then(|| {
            let id = crate::DfsMetadataShardId::new(shard.shard_id.clone());
            let root = crate::local_dfs_metadata_shard_path(data, &id);
            crate::metadata_backend::ConcurrentWriteCuts::capture(id, root)
        });
        if interrupt == Interrupt::Replies {
            native.install_fault(crate::test_runtime::FaultRule {
                source: Some(caller.clone()),
                target: Some(primary.clone()),
                route: Some(crate::DFS_DATA_NAMESPACE_ROUTE.into()),
                call_id: None,
                origin: Some(crate::test_runtime::RpcOrigin::ExplicitFixtureRpc),
                remaining_hits: 2,
                action: crate::test_runtime::FaultAction::LoseReplyAfterDispatch,
            });
        }
        let withheld = Arc::new(AtomicBool::new(false));
        let publisher = (interrupt == Interrupt::CatchUp).then(|| {
            let operation_id = op_a.clone();
            let withheld = Arc::clone(&withheld);
            install_daemon_dfs_pre_dispatch_test_hook(
                data,
                Arc::new(move |point, cmd, _| {
                    use crate::inline_preparation::WITHHOLD_AUTHORITY_SUFFIX;
                    match point {
                        DaemonDfsPreDispatchTestPoint::BeforeExecute { .. }
                            if cmd.is_some_and(|cmd| cmd.request_id == "a") =>
                        {
                            // Withhold the foreground suffix once. The ordinary
                            // publisher must use actual frames and its own ACKs.
                            WITHHOLD_AUTHORITY_SUFFIX.with(|slot| {
                                *slot.borrow_mut() = Some((operation_id.clone(), withheld.clone()))
                            });
                        }
                        DaemonDfsPreDispatchTestPoint::AfterReport { .. } => {
                            WITHHOLD_AUTHORITY_SUFFIX.with(|slot| slot.borrow_mut().take());
                        }
                        _ => {}
                    }
                    Ok(())
                }),
            )
        });
        let a = if interrupt == Interrupt::Budget {
            let request = crate::routes::with_dfs_request_budget(
                crate::dfs_message_rpc_request(&first).unwrap(),
                Duration::from_millis(800),
            );
            runtime.spawn(native.rpc_result_future(
                caller,
                primary,
                sinomo_core::network::ObjectRpcCall::value(request),
                sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
            ))
        } else {
            runtime.spawn(rpc(&first))
        };
        let mut reserved = None;
        let simultaneous = barrier.as_ref().map(|_| {
            let next = || {
                ready
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .expect("both bindings durable")
            };
            if ready_pair {
                assert_eq!(next(), "a");
            }
            let b = runtime.spawn(rpc(&second));
            if ready_pair {
                assert_eq!(next(), "b");
                if interrupt == Interrupt::ReadyReserved {
                    // Both bindings are durable, but B is fenced before
                    // A can offer its own prepare for a shared flush.
                    reserved = Some(reserve_b());
                }
            } else {
                assert_ne!(next(), next());
                release_second.send(()).unwrap();
            }
            release.send(()).unwrap();
            b
        });
        before_delivery
            .as_ref()
            .map(|(_, r)| r)
            .unwrap_or(&held_a)
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("A reached receiver");
        let seq = pending(&op_a);
        if let Some(publisher) = publisher {
            assert!(withheld.load(Ordering::Acquire));
            // No authority probe has reached the member. Its copy of
            // this prepare came through ordinary journal replication.
            let held = native
                .node_metadata(member)
                .unwrap()
                .prepared_operation_record(&op_a)
                .unwrap()
                .expect("the publisher sent A's hidden frame");
            assert_eq!(held.digest.prepare_sequence, seq);
            assert_eq!(held.status, DfsPreparedOperationStatus::Prepared);
            drop(publisher);
            let (gate, _) = before_delivery.take().unwrap();
            gate.add_permits(32);
            held_a
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("the member certified the fresh probe");
        }
        if interrupt == Interrupt::Generation {
            // Occupy both return paths before any later prefix can
            // trigger a retry. Only a change of authority can wake A.
            held_a
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("the alternate route reached the old generation");
        }
        if interrupt == Interrupt::LostRound {
            // The direct call and its routed confirmation have both
            // reached the receiver. Lose both actual replies. Withhold
            // every answer to the next send before introducing B.
            held_a
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("routed confirmation");
            native.clear_faults();
            let (gate, next, _) = hold_reply(&base_a.object_id, "write-a");
            gate_a.close();
            gate_a = gate;
            held_a = next;
            held_a
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("A repeated its prepare");
            assert_eq!(pending(&op_a), seq);
        }
        if interrupt == Interrupt::Stalled {
            // The direct transfer cannot install even a single byte. A
            // confirmation without content cannot satisfy this holder.
            gate_a.add_permits(32);
            let (gate, _) = before_delivery.take().unwrap();
            let answer = receipt(runtime.block_on(a).unwrap(), "write-a");
            assert_eq!(answer.object_id, base_a.object_id);
            assert_eq!(
                client.posix_read_file_distributed(A).unwrap(),
                vec![1; 4096]
            );
            assert_eq!(receipt(runtime.block_on(rpc(&replay_a)), "write-a"), answer);
            let held = native
                .node_metadata(member)
                .unwrap()
                .prepared_operation_record(&op_a)
                .unwrap()
                .unwrap();
            assert_eq!(held.digest.prepare_sequence, seq);
            gate.add_permits(32);
            drop((client, scheduler));
            native.close().unwrap();
            return;
        }
        if optional && let Some((_, reached)) = &outside_gate {
            reached
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("outside holder received A");
        }
        let late_need = |key| {
            native
                .node_metadata(primary)
                .unwrap()
                .repair_index_needs(
                    &crate::DfsMetadataShardId::new(shard.shard_id.clone()),
                    &[key],
                )
                .unwrap()
                .needs
                .pop()
                .map(|(_, need)| need)
        };
        let earlier = late.map(|(pause, id, key)| {
            assert!(late_need(key.clone()).unwrap().publication_reserved);
            {
                // Exercise snapshot restoration and both terminal
                // resolutions on a detached copy of the actual prepare.
                use crate::metadata_table_store::{
                    metadata_tables_from_snapshot, metadata_tables_snapshot,
                };
                use crate::metadata_tables::{
                    DfsMetadataTableRollback, assert_repair_index_matches_rows,
                };
                let view = native.node_metadata(primary).unwrap();
                let store = view
                    .shard_backend(&crate::DfsMetadataShardId::new(shard.shard_id.clone()))
                    .unwrap();
                let snapshot = store.current_tables_snapshot().unwrap();
                let mut restored =
                    metadata_tables_from_snapshot(metadata_tables_snapshot(&snapshot)).unwrap();
                assert_eq!(restored.repair_index(), snapshot.repair_index());
                let record = view.prepared_operation_record(&op_a).unwrap().unwrap();
                for status in [
                    DfsPreparedOperationStatus::Aborted,
                    DfsPreparedOperationStatus::Superseded,
                ] {
                    let mut rollback = DfsMetadataTableRollback::default();
                    restored
                        .apply_checked_with_rollback(
                            crate::metadata_records::DfsMetadataTableOp::ResolvePreparedOperation {
                                digest: record.digest.clone(),
                                status,
                            },
                            &mut rollback,
                        )
                        .unwrap();
                    assert!(
                        !restored
                            .repair_index()
                            .get(&key)
                            .unwrap()
                            .publication_reserved
                    );
                    assert_repair_index_matches_rows(&restored, "resolution");
                    rollback.rollback(&mut restored);
                    assert_eq!(restored.repair_index(), snapshot.repair_index());
                    assert!(restored.take_repair_index_changed().is_empty());
                }
            }
            let (completed, report) = mpsc::channel();
            let _hook = install_daemon_dfs_pre_dispatch_test_hook(
                data,
                Arc::new(move |point, cmd, _| {
                    if let DaemonDfsPreDispatchTestPoint::AfterReport {
                        succeeded,
                        committed_work,
                    } = point
                        && cmd.is_some_and(|cmd| cmd.request_id == id)
                    {
                        let _ = completed.send((succeeded, committed_work));
                    }
                    Ok(())
                }),
            );
            pause.release();
            let (success, work) = report
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("the prior repair returned without awaiting the held overwrite");
            assert!(success);
            assert!(!work.publish_metadata);
            assert!(late_need(key.clone()).unwrap().publication_reserved);
            assert_eq!(pending(&op_a), seq);
            key
        });
        if interrupt == Interrupt::Recovery {
            let stage_calls = || {
                native
                    .rpc_observations()
                    .into_iter()
                    .filter(|c| c.source == *primary && c.route == crate::DFS_DATA_STAGE_BLOB_ROUTE)
                    .map(|c| c.call_id)
                    .collect::<std::collections::BTreeSet<_>>()
            };
            let previous = stage_calls();
            // The first response already owns its closed gate. Intercept
            // the next probe separately, before ending the served request.
            native.clear_faults();
            let (gate, resumed, _) = hold_reply(&base_a.object_id, "write-a");
            a.abort();
            assert!(matches!(runtime.block_on(a), Err(error) if error.is_cancelled()));
            resumed
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("same-epoch recovery reached the member");
            // A synchronous reopen can rebuild the visible projection
            // while recovery awaits its member. It must neither yield as
            // cancelled nor drive the pending intent a second time.
            crate::runtime_host::with_daemon_dfs_exact_shard_service(
                data,
                &runtime,
                &shard,
                "rebind-during-recovery",
                |service| {
                    service.set_transport_operation_deadline(Some(deadline));
                    service.hydrate_from_metadata_backend().unwrap();
                    let visible = service.lookup_sifs_path(A).unwrap().unwrap();
                    assert_eq!(visible.version.as_str(), base_a.version);
                    assert!(service.replication.recovery_exchanges.is_empty());
                    assert!(
                        !service
                            .writes
                            .pending_writes
                            .contains_key(op_a.strip_prefix("write:").unwrap())
                    );
                },
            )
            .unwrap();
            // The caller's live claim has gone. A conflicting operation
            // must observe the surviving prepare and park outside the
            // shard, rather than driving another peer round itself.
            let (parked, observed) = mpsc::channel();
            let conflict_hook = install_daemon_dfs_pre_dispatch_test_hook(
                data,
                Arc::new(move |point, cmd, _| {
                    if let DaemonDfsPreDispatchTestPoint::InlineWriteClaimPending = point
                        && let Some(cmd) = cmd
                    {
                        let _ = parked.send(cmd.request_id.clone());
                    }
                    Ok(())
                }),
            );
            let mut rename = same.clone();
            rename.request_id = "after-departure".into();
            let crate::DfsNetworkMessage::NamespaceRequest(ns) = &mut rename.routed_message.message
            else {
                unreachable!()
            };
            ns.request_id = rename.request_id.clone();
            ns.operation = crate::DfsNamespaceOperation::Rename {
                from: A.into(),
                to: "/services/after-departure".into(),
            };
            let waiting = runtime.spawn(rpc(&rename));
            assert_eq!(
                observed
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .expect("rename waits for recovery"),
                rename.request_id
            );
            let parent = client.posix_stat_distributed("/services").unwrap();
            let target = crate::DfsPosixDirectorySyncTarget {
                file_system_id: shard.file_system_id.clone(),
                object_id: parent.object_id,
                path: "/services".into(),
                version: parent.version,
            };
            let mut sync = rename.clone();
            sync.request_id = "sync-after-departure".into();
            sync.routed_message.frame_id = 17;
            sync.routed_message.message_id = 17;
            let crate::DfsNetworkMessage::NamespaceRequest(ns) = &mut sync.routed_message.message
            else {
                unreachable!()
            };
            ns.request_id = sync.request_id.clone();
            ns.operation = crate::DfsNamespaceOperation::DirectorySync {
                path: target.path.clone(),
                target: target.clone(),
            };
            let barrier = runtime.spawn(rpc(&sync));
            while observed
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("sync waits for recovery")
                != sync.request_id
            {}
            let b = receipt(runtime.block_on(rpc(&second)), "write-b");
            assert!(!waiting.is_finished() && !barrier.is_finished());
            waiting.abort();
            assert!(matches!(runtime.block_on(waiting), Err(e) if e.is_cancelled()));
            drop(conflict_hook);
            assert_eq!(
                client.posix_read_file_distributed(B).unwrap(),
                vec![2; 4096]
            );
            assert_eq!(pending(&op_a), seq);
            // All holders are members. A second, ordinary stage would
            // wait on the same paused answer under global maintenance.
            assert_eq!(stage_calls(), previous);
            let mut publications = scheduler.publications.subscribe();
            gate_a.add_permits(32);
            gate.add_permits(32);
            // No retry or manual maintenance request drives recovery.
            // Observe an actual durable commit before retrieving the reply.
            loop {
                let current = native
                    .node_metadata(primary)
                    .unwrap()
                    .prepared_operation_record(&op_a)
                    .unwrap()
                    .unwrap();
                assert_eq!(current.digest.prepare_sequence, seq);
                if current.status == DfsPreparedOperationStatus::Committed {
                    break;
                }
                runtime.block_on(async {
                    tokio::time::timeout(
                        deadline.saturating_duration_since(Instant::now()),
                        publications.changed(),
                    )
                    .await
                    .expect("the released prepare committed without its caller")
                    .unwrap();
                });
            }
            let result = runtime.block_on(barrier).unwrap().unwrap();
            let response: crate::DfsMessageResponse = runtime
                .block_on(result.into_materialized_value_response(64 * 1024))
                .unwrap()
                .decode_body()
                .unwrap();
            assert!(response.outbound_messages.iter().any(|m| matches!(&m.message,
                crate::DfsNetworkMessage::NamespaceResponse(answer)
                if answer.request_id == sync.request_id
                    && matches!(&answer.posix_coordination_result, Some(crate::DfsPosixCoordinationResult::DirectorySync(certificate)) if certificate.target == target)
            )), "the pending sync must certify its own target: {response:?}");
            let a = receipt(runtime.block_on(rpc(&replay_a)), "write-a");
            assert_eq!(a.object_id, base_a.object_id);
            assert_eq!(receipt(runtime.block_on(rpc(&replay_b)), "write-b"), b);
            drop((client, scheduler));
            native.close().unwrap();
            return;
        }
        if ready_pair {
            // B is still outside the lane after its binding sync. Only
            // A's prepare flush could have occupied the adjacent slot.
            let object = crate::DfsObjectId::new(&base_b.object_id).unwrap();
            let intent = crate::intent::stable_write_intent_id(caller, &object, "write-b");
            let op_b = format!("write:{intent}");
            if reserved.is_none() {
                assert_eq!(pending(&op_b), seq + 1);
            }
            let view = native.node_metadata(primary).unwrap();
            if reserved.is_some() {
                assert!(view.prepared_operation_record(&op_b).unwrap().is_none());
                assert!(view.get_intent(&object, &intent).unwrap().is_none());
            }
            assert_eq!(
                view.get_object(&object).unwrap().unwrap().version.as_str(),
                base_b.version
            );
            assert!(
                view.get_namespace_request_receipt(caller, "write-b")
                    .unwrap()
                    .is_none()
            );
            drop(view);
            if let Some(row) = reserved {
                release_b(&row);
            }
            release_second.send(()).unwrap();
        }
        let mut duplicates = Vec::new();
        if interrupt == Interrupt::Conflicts {
            let (waiting, observed) = mpsc::channel();
            let guard = install_daemon_dfs_pre_dispatch_test_hook(
                data,
                Arc::new(move |point, cmd, _| {
                    if matches!(
                        point,
                        DaemonDfsPreDispatchTestPoint::InlineWriteClaimPending
                    ) {
                        waiting.send(cmd.unwrap().request_id.clone()).unwrap();
                    }
                    Ok(())
                }),
            );
            let parent = client.posix_stat_distributed("/services").unwrap();
            let target = crate::DfsPosixFileSyncTarget {
                kind: crate::DfsPosixSyncKind::File,
                file_system_id: shard.file_system_id.clone(),
                object_id: crate::DfsObjectId::new(&base_a.object_id).unwrap(),
                path: A.into(),
                version: crate::DfsVersion::new(&base_a.version).unwrap(),
                content_hash: base_a.content_hash.clone().unwrap(),
            };
            let directory = crate::DfsPosixDirectorySyncTarget {
                file_system_id: shard.file_system_id.clone(),
                object_id: parent.object_id,
                path: "/services".into(),
                version: parent.version,
            };
            use crate::DfsNamespaceOperation as Op;
            for (index, operation) in [
                Op::Rename {
                    from: A.into(),
                    to: "/services/moved".into(),
                },
                Op::Unlink { path: A.into() },
                Op::Hardlink {
                    existing_path: A.into(),
                    link_path: "/services/alias".into(),
                },
                Op::FileSync {
                    path: A.into(),
                    target: target.clone(),
                },
                Op::FileSync {
                    path: "/services/alias".into(),
                    target,
                },
                Op::DirectorySync {
                    path: "/services".into(),
                    target: directory,
                },
            ]
            .into_iter()
            .enumerate()
            {
                let mut blocked = same.clone();
                let crate::DfsNetworkMessage::NamespaceRequest(ns) =
                    &mut blocked.routed_message.message
                else {
                    unreachable!()
                };
                ns.operation = operation;
                ns.request_id = format!("conflict-{index}");
                blocked.request_id = ns.request_id.clone();
                blocked.routed_message.frame_id = 20 + index as u64;
                blocked.routed_message.message_id = 20 + index as u64;
                let call = runtime.spawn(rpc(&blocked));
                assert_eq!(
                    observed
                        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                        .unwrap(),
                    blocked.request_id
                );
                call.abort();
                assert!(matches!(runtime.block_on(call),Err(e) if e.is_cancelled()));
            }
            let mut conditional = same.clone();
            let crate::DfsNetworkMessage::NamespaceRequest(ns) =
                &mut conditional.routed_message.message
            else {
                unreachable!()
            };
            ns.request_id = "conditional".into();
            conditional.request_id = ns.request_id.clone();
            conditional.routed_message.frame_id = 40;
            conditional.routed_message.message_id = 40;
            let Op::WriteFile { expected, .. } = &mut ns.operation else {
                unreachable!()
            };
            *expected = Some(crate::DfsNamespaceObjectPrecondition {
                object_id: crate::DfsObjectId::new(&base_a.object_id).unwrap(),
                version: crate::DfsVersion::new(&base_a.version).unwrap(),
            });
            for message in [&same, &changed, &conditional, &replay_a] {
                let call = runtime.spawn(rpc(message));
                assert_eq!(
                    observed
                        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                        .unwrap(),
                    message.request_id
                );
                if message.request_id == "same" {
                    call.abort();
                    assert!(matches!(runtime.block_on(call),Err(e) if e.is_cancelled()));
                } else {
                    duplicates.push(call);
                }
            }
            drop(guard);
        }
        let start_b = || simultaneous.unwrap_or_else(|| runtime.spawn(rpc(&second)));
        let b = if let Some((gate_b, held_b, op_b)) = hold_b {
            if let Some(base_c) = base_c {
                let (gate_c, held_c, op_c) = hold_reply(&base_c.object_id, "write-c");
                let (stored, ready) = mpsc::channel();
                let (release_b, resume_b) = mpsc::channel();
                let resume_b = Mutex::new(resume_b);
                let (release_c, resume_c) = mpsc::channel();
                let resume_c = Mutex::new(resume_c);
                let paired = Arc::new(AtomicBool::new(false));
                let synced = Arc::clone(&paired);
                let hook = install_daemon_dfs_pre_dispatch_test_hook(
                    data,
                    Arc::new(move |point, command, _| {
                        use DaemonDfsPreDispatchTestPoint as Point;
                        match (command.map(|c| c.request_id.as_str()), point) {
                            (Some(id @ ("b" | "c")), Point::AfterInlineContentPersistence)
                                if staged || id == "c" =>
                            {
                                stored.send(id.to_owned()).unwrap();
                                let resume = if id == "b" { &resume_b } else { &resume_c };
                                resume
                                    .lock()
                                    .unwrap()
                                    .recv_timeout(
                                        deadline.saturating_duration_since(Instant::now()),
                                    )
                                    .expect("release after durable content");
                            }
                            (Some("a"), Point::BeforeExecute { .. }) => {
                                let flag = Arc::clone(&synced);
                                AFTER_GROUP_SYNC.with(|slot| {
                                    *slot.borrow_mut() = Some(Box::new(move || {
                                        flag.store(true, Ordering::Release);
                                    }));
                                });
                            }
                            _ => {}
                        }
                        Ok(())
                    }),
                );
                let stored_id = || {
                    ready
                        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                        .expect("durable content")
                };
                let wait_for_b = || {
                    held_b
                        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                        .expect("B reached receiver");
                    assert_eq!(pending(&op_b), seq + 1);
                };
                let b = start_b();
                // Either B publishes while A's reply is held, or B and C
                // both reach storage with only one prepare position free.
                let (answer_b, waiting_b) = if staged {
                    assert_eq!(stored_id(), "b");
                    (None, Some(b))
                } else {
                    wait_for_b();
                    gate_b.add_permits(32);
                    (Some(receipt(runtime.block_on(b).unwrap(), "write-b")), None)
                };
                assert_eq!(pending(&op_a), seq);
                let c = runtime.spawn(rpc(&third));
                assert_eq!(stored_id(), "c");
                if staged {
                    release_b.send(()).unwrap();
                    wait_for_b();
                }
                // A and B fill the window in the staged case. B cannot
                // pair C with its own prepare. Only A's commit can do so.
                assert!(
                    native
                        .node_metadata(primary)
                        .unwrap()
                        .prepared_operation_record(&op_c)
                        .unwrap()
                        .is_none()
                );
                gate_a.add_permits(32);
                let answer_a = receipt(runtime.block_on(a).unwrap(), "write-a");
                assert!(paired.load(Ordering::Acquire));
                assert_eq!(pending(&op_c), seq + if staged { 3 } else { 4 });
                assert!(held_c.try_recv().is_err());
                release_c.send(()).unwrap();
                held_c
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .expect("C sent its own probe");
                drop(hook);
                assert!(!c.is_finished());
                let view = native.node_metadata(primary).unwrap();
                let object = crate::DfsObjectId::new(&base_c.object_id).unwrap();
                assert_eq!(
                    view.get_object(&object).unwrap().unwrap().version.as_str(),
                    base_c.version
                );
                assert!(
                    view.get_namespace_request_receipt(caller, "write-c")
                        .unwrap()
                        .is_none()
                );
                drop(view);
                gate_c.add_permits(32);
                let answer_c = receipt(runtime.block_on(c).unwrap(), "write-c");
                let cuts = cuts.unwrap();
                let answer_b = if let Some(b) = waiting_b {
                    assert!(!b.is_finished());
                    assert_eq!(pending(&op_b), seq + 1);
                    gate_b.add_permits(32);
                    let reply = receipt(runtime.block_on(b).unwrap(), "write-b");
                    cuts.check(
                        seq,
                        &[("write-a", 0, 2), ("write-b", 1, 5), ("write-c", 3, 4)],
                        2,
                    );
                    reply
                } else {
                    cuts.check(
                        seq,
                        &[("write-a", 0, 3), ("write-b", 1, 2), ("write-c", 4, 5)],
                        3,
                    );
                    answer_b.unwrap()
                };
                for (id, original, retry, path, byte) in [
                    ("write-a", answer_a, replay_a, A, 1),
                    ("write-b", answer_b, replay_b, B, 2),
                    ("write-c", answer_c, replay_c.unwrap(), C, 3),
                ] {
                    assert_eq!(receipt(runtime.block_on(rpc(&retry)), id), original);
                    assert_eq!(
                        client.posix_read_file_distributed(path).unwrap(),
                        vec![byte; 4096]
                    );
                }
                drop((client, scheduler));
                native.close().unwrap();
                return;
            }
            let b = start_b();
            held_b
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("B reached receiver");
            let seq_b = pending(&op_b);
            assert_ne!(seq_b, seq);
            if interrupt != Interrupt::Simultaneous {
                assert!(seq_b > seq);
            }
            assert!(!a.is_finished() && !b.is_finished());
            gate_b.add_permits(32);
            b
        } else {
            start_b()
        };
        if interrupt == Interrupt::Replies {
            assert!(runtime.block_on(b).unwrap().is_err());
            let original = |id: &str| {
                let store = native.node_metadata(primary).unwrap();
                store
                    .get_namespace_request_receipt(caller, id)
                    .unwrap()
                    .unwrap()
            };
            let b_result = original("write-b");
            assert_eq!(pending(&op_a), seq);
            gate_a.add_permits(32);
            assert!(runtime.block_on(a).unwrap().is_err());
            let a_result = original("write-a");
            native.assert_fault_budgets().unwrap();
            native.clear_faults();
            drop((client, scheduler));
            native.stop_node(primary).unwrap();
            native.reopen_node(primary.clone()).unwrap();
            native
                .wait_published_configuration_current(primary)
                .unwrap();
            for (request, expected) in [(replay_b, b_result), (replay_a, a_result)] {
                let reply = runtime.block_on(native.rpc_result_future(
                    caller,
                    primary,
                    sinomo_core::network::ObjectRpcCall::value(
                        crate::dfs_message_rpc_request(&request).unwrap(),
                    ),
                    sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
                ));
                let result = receipt(reply, &expected.request_id);
                assert_eq!(
                    Some(crate::DfsPosixCoordinationResult::FileWritten(result)),
                    expected.posix_coordination_result
                );
            }
            native.close().unwrap();
            return;
        }
        let answer_b = receipt(runtime.block_on(b).unwrap(), "write-b");
        assert_eq!(pending(&op_a), seq);
        assert!(!a.is_finished());
        assert!(duplicates.iter().all(|call| !call.is_finished()));
        if let Some(gate) = commit_gate {
            crate::control_plane::check_concurrent_takeover(
                &native,
                &shard,
                &op_a,
                B,
                &answer_b.version,
            );
            a.abort();
            gate_a.add_permits(32);
            gate.add_permits(32);
            native.clear_faults();
            drop((client, scheduler));
            native.close().unwrap();
            return;
        }
        assert_eq!(
            client.posix_read_file_distributed(B).unwrap(),
            vec![2; 4096]
        );
        drop(barrier);
        if let Some((gate, _)) = before_delivery {
            // B carried A's prepare first. The shorter original cut cannot
            // clear B's floor. Hold the re-probe after actual certification.
            let held = native
                .node_metadata(member)
                .unwrap()
                .prepared_operation_record(&op_a)
                .unwrap()
                .unwrap();
            assert_eq!(held.digest.prepare_sequence, seq);
            assert_eq!(held.status, DfsPreparedOperationStatus::Prepared);
            gate.add_permits(32);
            held_a
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("fresh A probe reached the advanced member");
            let answer = receipt(runtime.block_on(rpc(&third)), "write-c");
            assert_eq!(answer.object_id, base_b.object_id);
            assert_eq!(
                client.posix_read_file_distributed(B).unwrap(),
                vec![3; 4096]
            );
            assert_eq!(pending(&op_a), seq);
        }
        if interrupt == Interrupt::Restart {
            a.abort();
            assert!(matches!(runtime.block_on(a), Err(error) if error.is_cancelled()));
            assert_eq!(pending(&op_a), seq);
            drop((client, scheduler));
            native.stop_node(primary).unwrap();
            gate_a.add_permits(32);
            native.clear_faults();
            native.reopen_node(primary.clone()).unwrap();
            native
                .wait_published_configuration_current(primary)
                .unwrap();
            let retry = |message: &crate::DfsMessageCommand| {
                runtime.block_on(native.rpc_result_future(
                    caller,
                    primary,
                    sinomo_core::network::ObjectRpcCall::value(
                        crate::dfs_message_rpc_request(message).unwrap(),
                    ),
                    sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
                ))
            };
            assert_eq!(receipt(retry(&replay_b), "write-b"), answer_b);
            let answer_a = receipt(retry(&replay_a), "write-a");
            assert_eq!(answer_a.object_id, base_a.object_id);
            let committed = native
                .node_metadata(primary)
                .unwrap()
                .prepared_operation_record(&op_a)
                .unwrap()
                .unwrap();
            assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
            assert_eq!(committed.digest.prepare_sequence, seq);
            let mut fresh = native.client(caller).unwrap();
            assert_eq!(fresh.posix_read_file_distributed(B).unwrap(), vec![2; 4096]);
            assert_eq!(fresh.posix_read_file_distributed(A).unwrap(), vec![1; 4096]);
            drop(fresh);
            native.close().unwrap();
            return;
        }
        let answer_a = if interrupt == Interrupt::Generation {
            // The old replies cover a superset of the new membership. The
            // sole remote content holder now needs a distinct outside call.
            crate::control_plane::shrink(&native, &shard, caller, 2);
            let (gate, observed) = outside_gate.take().unwrap();
            // Every answer to the old round stays held. The changed
            // requirement itself must wake the exchange.
            observed
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("new generation asked the now-external holder");
            assert_eq!(pending(&op_a), seq);
            assert!(!a.is_finished());
            gate_a.add_permits(32);
            gate.add_permits(32);
            receipt(runtime.block_on(a).unwrap(), "write-a")
        } else if interrupt == Interrupt::Hedge {
            // Only the routed path can supply the withheld direct answer.
            let answer = receipt(runtime.block_on(a).unwrap(), "write-a");
            gate_a.add_permits(32);
            answer
        } else if interrupt == Interrupt::Budget {
            let result = runtime.block_on(a).unwrap();
            assert!(
                result.is_err(),
                "an unanswered durable prepare cannot succeed"
            );
            assert_eq!(pending(&op_a), seq);
            gate_a.add_permits(32);
            receipt(runtime.block_on(rpc(&replay_a)), "write-a")
        } else if interrupt == Interrupt::Depart {
            a.abort();
            assert!(matches!(runtime.block_on(a), Err(error) if error.is_cancelled()));
            assert_eq!(pending(&op_a), seq);
            scheduler.concurrent_inline.store(false, Ordering::Release);
            gate_a.add_permits(32);
            receipt(runtime.block_on(rpc(&replay_a)), "write-a")
        } else {
            gate_a.add_permits(32);
            receipt(runtime.block_on(a).unwrap(), "write-a")
        };
        if let Some((gate, _)) = outside_gate {
            // A's own metadata and W confirmed copies are sufficient.
            let view = native.node_metadata(primary).unwrap();
            let record = view.prepared_operation_record(&op_a).unwrap().unwrap();
            let entry = record.committed_entry.as_ref().unwrap();
            assert!(entry.unconfirmed_holders.contains(caller));
            gate.add_permits(32);
        }
        if let Some(key) = earlier {
            // The old demand either retired with the head or survived
            // because of retention. Neither case leaves a reservation.
            assert!(late_need(key).is_none_or(|need| !need.publication_reserved));
        }
        if !duplicates.is_empty() {
            let identical = runtime.block_on(duplicates.pop().unwrap()).unwrap();
            assert_eq!(receipt(identical, "write-a"), answer_a);
            // Both the changed body and the conditional write against
            // the original base must be rejected, for their own reasons.
            assert_eq!(duplicates.len(), 2);
            for call in duplicates {
                let answer = runtime.block_on(call).unwrap().unwrap();
                let rejected: crate::DfsMessageResponse = runtime
                    .block_on(answer.into_materialized_value_response(64 * 1024))
                    .unwrap()
                    .decode_body()
                    .unwrap();
                assert!(rejected.outbound_messages.iter().any(|m| matches!(&m.message,
                    crate::DfsNetworkMessage::NamespaceResponse(answer) if matches!(answer.result,
                        crate::DfsNamespaceResult::Rejected { posix_error: Some(crate::DfsNamespacePosixError::Conflict {..}), .. }))), "{rejected:?}");
            }
        }
        assert_eq!(answer_a.object_id, base_a.object_id);
        assert_eq!(answer_b.object_id, base_b.object_id);
        let committed = native
            .node_metadata(primary)
            .unwrap()
            .prepared_operation_record(&op_a)
            .unwrap()
            .unwrap();
        assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
        assert_eq!(committed.digest.prepare_sequence, seq);
        assert_eq!(
            client.posix_read_file_distributed(A).unwrap(),
            vec![1; 4096]
        );
        assert_eq!(
            answer_a,
            receipt(runtime.block_on(rpc(&replay_a)), "write-a")
        );
        assert_eq!(
            answer_b,
            receipt(runtime.block_on(rpc(&replay_b)), "write-b")
        );
        if let Some(cuts) = cuts {
            cuts.check(seq, &[("write-a", 0, 3), ("write-b", 1, 2)], 0);
        }
        drop((client, scheduler));
        native.close().unwrap();
        return;
    }
    let (events, observed) = mpsc::channel();
    let (resume_a, wait_a) = mpsc::channel();
    let (resume_b, wait_b) = mpsc::channel();
    let wait_a = Arc::new(Mutex::new(wait_a));
    let wait_b = Mutex::new(wait_b);
    let plan_a = AtomicBool::new(true);
    let plan_b = AtomicBool::new(true);
    let hook = install_daemon_dfs_pre_dispatch_test_hook(
        data,
        Arc::new(move |point, command, _| {
            use DaemonDfsPreDispatchTestPoint as Point;
            let Some(command) = command else {
                return Ok(());
            };
            let wait = match (command.request_id.as_str(), point) {
                ("a", Point::BeforeExecute { admission_held }) => {
                    assert!(admission_held);
                    if plan_a.swap(false, Ordering::SeqCst) {
                        events.send("plan A").unwrap();
                        Some(wait_a.as_ref())
                    } else {
                        events.send("publish A").unwrap();
                        let fanout = Arc::clone(&wait_a);
                        AFTER_INLINE_FANOUT.with(|slot| {
                            *slot.borrow_mut() =
                                Some(Box::new(move || {
                                    fanout.lock().unwrap().recv_timeout(
                                    deadline.saturating_duration_since(Instant::now()),
                                ).expect("successor storage did not overlap the first peer round");
                                }));
                        });
                        let synced = events.clone();
                        AFTER_GROUP_SYNC.with(|slot| {
                            *slot.borrow_mut() = Some(Box::new(move || {
                                let _ = synced.send("commit A and prepare B synced");
                            }));
                        });
                        None
                    }
                }
                ("a", Point::AfterInlineContentPersistence) => {
                    events.send("store A").unwrap();
                    Some(wait_a.as_ref())
                }
                ("b", Point::BeforeExecute { admission_held }) => {
                    assert!(admission_held);
                    if plan_b.swap(false, Ordering::SeqCst) {
                        events.send("plan B").unwrap();
                        Some(&wait_b)
                    } else {
                        events.send("publish B").unwrap();
                        None
                    }
                }
                ("b", Point::AfterInlineContentPersistence) => {
                    events.send("stored B").unwrap();
                    Some(&wait_b)
                }
                _ => None,
            };
            if let Some(wait) = wait {
                wait.lock()
                    .unwrap()
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .unwrap_or_else(|e| {
                        panic!("{} stalled at {point:?} ({e})", command.request_id)
                    });
            }
            if interrupt != Interrupt::None
                && command.request_id == "b"
                && matches!(point, Point::AfterInlineContentPersistence)
            {
                return Err(crate::DfsError::Network {
                    message: "lost second invocation before readmission".into(),
                });
            }
            Ok(())
        }),
    );
    let expect = |phase| {
        let seen = observed
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|e| panic!("waiting for {phase} ({e})"));
        assert_eq!(seen, phase);
    };
    // Queue an actual turn while each first pass is paused. Taking that
    // turn proves the worker released its admission before we continue.
    let yield_to_waiter = |resume: &mpsc::Sender<()>| {
        let mut waiter = Box::pin(scheduler.admit(&scope));
        runtime.block_on(std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(waiter.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        }));
        resume.send(()).unwrap();
        let admission = runtime.block_on(async {
            tokio::time::timeout_at(deadline.into(), waiter)
                .await
                .expect("first pass never yielded the shard")
                .unwrap()
        });
        drop(admission);
    };
    let write_a = runtime.spawn(rpc(&first));
    expect("plan A");
    yield_to_waiter(&resume_a);
    expect("store A");
    let write_b = runtime.spawn(rpc(&second));
    expect("plan B");
    yield_to_waiter(&resume_b);
    // Reserve B after it yielded its lane. The file's version, path and
    // placement still match its plan. Only the source row fences the write.
    let reservation = (interrupt == Interrupt::SourceReserved).then(reserve_b);
    // Allow A to reach its real peer round. Only after B's storage is
    // durable can A have a second frame to consider for its commit.
    resume_a.send(()).unwrap();
    expect("publish A");
    expect("stored B");
    let (response_a, response_b) = if interrupt == Interrupt::BeforeSync {
        // B departs with its binding, before A accepts any journal work.
        resume_b.send(()).unwrap();
        let response_b = runtime.block_on(write_b).unwrap();
        resume_a.send(()).unwrap();
        (runtime.block_on(write_a).unwrap(), response_b)
    } else {
        resume_a.send(()).unwrap();
        let response_a = runtime.block_on(write_a).unwrap();
        resume_b.send(()).unwrap();
        (response_a, runtime.block_on(write_b).unwrap())
    };
    drop(hook);
    let phases = observed.try_iter().collect::<Vec<_>>();
    let a = receipt(response_a, "write-a");
    let expected: &[&str] = match interrupt {
        Interrupt::None => &["commit A and prepare B synced", "publish B"],
        Interrupt::AfterSync => &["commit A and prepare B synced"],
        Interrupt::BeforeSync | Interrupt::SourceReserved => &[],
        _ => unreachable!("concurrent cases return above"),
    };
    assert_eq!(
        phases.as_slice(),
        expected,
        "primary {primary:?}, shard {shard:?}, receipt {a:?}"
    );
    let b = if interrupt == Interrupt::None {
        receipt(response_b, "write-b")
    } else {
        assert!(
            response_b.is_err(),
            "interrupted B returned a reply, {phases:?}"
        );
        let object = crate::DfsObjectId::new(&base_b.object_id).unwrap();
        let intent = crate::intent::stable_write_intent_id(caller, &object, "write-b");
        let operation = format!("write:{intent}");
        // Inspect the primary's durable state before sending any request
        // that could recover B. A's authorization can only publish A.
        let before = {
            let store = native.node_metadata(primary).unwrap();
            let head = store.get_object(&object).unwrap().unwrap();
            assert_eq!(head.version.to_string(), base_b.version);
            assert_eq!(head.content_hash, base_b.content_hash);
            // A durable prepare installs the open intent and confirmed
            // primary receipt, never a terminal intent or visible head.
            let open = store.get_intent(&object, &intent).unwrap();
            assert_eq!(
                open.as_ref(),
                store
                    .prepared_operation_record(&operation)
                    .unwrap()
                    .as_ref()
                    .and_then(|record| record.prepared_intent.as_ref()),
            );
            assert!(
                store
                    .get_namespace_request(caller, "write-b")
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .get_namespace_request_receipt(caller, "write-b")
                    .unwrap()
                    .is_none()
            );
            store.prepared_operation_record(&operation).unwrap()
        };
        if interrupt == Interrupt::AfterSync {
            let record = before.as_ref().expect("A synced B's prepare");
            assert_eq!(record.status, DfsPreparedOperationStatus::Prepared);
            assert!(record.committed_entry.is_none());
        } else {
            assert!(before.is_none(), "ineligible B acquired a durable prepare");
        }
        if let Some(row) = reservation {
            release_b(&row);
        }
        drop(hold);
        let recovered = receipt(runtime.block_on(rpc(&recover_b)), "write-b");
        let committed = native
            .node_metadata(primary)
            .unwrap()
            .prepared_operation_record(&operation)
            .unwrap()
            .unwrap();
        assert_eq!(committed.status, DfsPreparedOperationStatus::Committed);
        if let Some(original) = before {
            assert_eq!(committed.digest, original.digest);
            assert_eq!(committed.payload, original.payload);
        }
        recovered
    };
    for (answer, base, path, id, byte, retry) in [
        (a, base_a, A, "write-a", 1, replay_a),
        (b, base_b, B, "write-b", 2, replay_b),
    ] {
        assert_eq!(answer.object_id, base.object_id);
        let object = crate::DfsObjectId::new(&answer.object_id).unwrap();
        assert_eq!(
            answer.version,
            crate::intent::stable_write_target_version(caller, &object, id).to_string()
        );
        assert_eq!(answer.size_bytes, Some(4096));
        let bytes = vec![byte; 4096];
        assert_eq!(answer.content_hash, Some(crate::content_hash(&bytes)));
        assert_eq!(receipt(runtime.block_on(rpc(&retry)), id), answer);
        assert_eq!(client.posix_read_file_distributed(path).unwrap(), bytes);
    }
    drop((client, scheduler));
    native.close().unwrap();
}

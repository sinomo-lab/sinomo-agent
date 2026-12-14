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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Interrupt {
    None,
    BeforeSync,
    AfterSync,
    SourceReserved,
}

fn grouped_overwrites(name: &str, interrupt: Interrupt) {
    const A: &str = "/services/grouped-inline-a";
    const B: &str = "/services/grouped-inline-b";
    let (native, owner, shard) =
        crate::test_support::current_native_metadata_service(name, 3, A).unwrap();
    drop(owner);
    let primary = &shard.primary_node_id;
    let caller = &shard.replica_node_ids[0];
    let mut placement =
        crate::DfsPlacementPolicy::new(sinomo_core::DfsObjectPolicy::ReplicatedEventual, 2, 3)
            .unwrap();
    placement.required_node_ids.push(primary.clone());
    for path in [A, B] {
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
    let [base_a, base_b] = [A, B].map(|path| {
        client
            .try_route_browser_write(path, path.as_bytes(), None)
            .unwrap()
            .unwrap()
    });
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
    let runtime = native.runtime_handle();
    let data = native.data_dir(primary);
    let scheduler = daemon_dfs_mutation_scheduler(data).unwrap();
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
    let reservation = (interrupt == Interrupt::SourceReserved).then(|| {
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
    });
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
    let receipt = |response: Result<sinomo_core::network::ObjectRpcResult, String>, id: &str| {
        let response = response.unwrap_or_else(|error| panic!("{id} failed ({error}), {phases:?}"));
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
            .unwrap_or_else(|| panic!("{id} had no namespace reply, {phases:?}"));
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
            "{answer:?}, {phases:?}"
        );
        let Some(crate::DfsPosixCoordinationResult::FileWritten(receipt)) =
            answer.posix_coordination_result
        else {
            panic!("{id} had no committed receipt, {phases:?}")
        };
        receipt
    };
    let a = receipt(response_a, "write-a");
    let expected: &[&str] = match interrupt {
        Interrupt::None => &["commit A and prepare B synced", "publish B"],
        Interrupt::AfterSync => &["commit A and prepare B synced"],
        Interrupt::BeforeSync | Interrupt::SourceReserved => &[],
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

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;

#[test]
fn inline_overwrite_releases_the_shard_during_content_io_but_keeps_its_request() {
    exercise_handoff("inline-preparation", Handoff::Resume);
}

#[test]
fn interrupted_binding_rejects_changed_bytes_without_stealing_the_original_id() {
    exercise_handoff("inline-interruption", Handoff::Interrupt);
}

#[test]
fn inline_overwrite_rejects_a_renamed_base_before_reusing_the_plan() {
    exercise_handoff("inline-renamed-base", Handoff::Rename);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Handoff {
    Resume,
    Interrupt,
    Rename,
}

fn exercise_handoff(name: &str, handoff: Handoff) {
    const PATH: &str = "/services/inline-preparation";
    const OTHER: &str = "/services/inline-preparation-other";
    let (native, owner, shard) =
        crate::test_support::current_native_metadata_service(name, 3, PATH).unwrap();
    drop(owner);
    let primary = &shard.primary_node_id;
    let caller = &shard.replica_node_ids[0];
    let mut placement =
        crate::DfsPlacementPolicy::new(sinomo_core::DfsObjectPolicy::ReplicatedEventual, 1, 2)
            .unwrap();
    placement.required_node_ids.push(primary.clone());
    let job = native
        .apply_placement_policy(primary, PATH, crate::DfsPlacementScope::SelfOnly, placement)
        .unwrap();
    // Complete the setup writer before pausing a real topology reader.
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
    native.wait_published_configuration_current(caller).unwrap();
    let mut client = native.client(caller).unwrap();
    for path in [PATH, OTHER] {
        client
            .try_route_browser_write(path, b"original", None)
            .unwrap()
            .unwrap();
    }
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
    let original = command("first", "overwrite", PATH, 1, 1);
    // A different path ensures the request identity alone excludes this call.
    let conflict = command("conflict", "overwrite", OTHER, 2, 2);
    let mut large = command("changed-attachment", "overwrite", PATH, 6, 6);
    let changed = command("changed", "overwrite", PATH, 4, 4);
    let retry = command("retry", "overwrite", PATH, 1, 5);
    let independent = command("independent", "another", OTHER, 3, 3);
    let runtime = native.runtime_handle();
    let data = native.data_dir(primary);
    let scheduler = daemon_dfs_mutation_scheduler(data).unwrap();
    let scope = dfs_message_execution_scope(&original);
    assert!(matches!(scope, DfsMessageExecutionScope::ExactShard { .. }));
    assert_eq!(dfs_message_execution_scope(&independent), scope);
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    let (events, observed) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let proceed = Mutex::new(proceed);
    let first_pass = AtomicBool::new(true);
    let hook = install_daemon_dfs_pre_dispatch_test_hook(
        data,
        Arc::new(move |point, command, _| {
            use DaemonDfsPreDispatchTestPoint as Point;
            let Some(command) = command else {
                return Ok(());
            };
            let pause = match (command.request_id.as_str(), point) {
                ("first", Point::ServedCommand) => {
                    events.send("command").unwrap();
                    false
                }
                ("first", Point::BeforeExecute { admission_held }) => {
                    assert!(admission_held);
                    let planning = first_pass.swap(false, Ordering::SeqCst);
                    events
                        .send(if planning { "plan" } else { "publish" })
                        .unwrap();
                    planning
                }
                (
                    "first",
                    Point::AfterReport {
                        committed_work,
                        succeeded: false,
                    },
                ) => {
                    assert_eq!(committed_work, Default::default());
                    events.send("yielded").unwrap();
                    false
                }
                ("first", Point::BeforeInlineContentPersistence) => {
                    events.send("store").unwrap();
                    // Only the overlap test needs to hold the topology read.
                    // The other cases intervene after the store releases it.
                    handoff == Handoff::Resume
                }
                ("first", Point::AfterInlineContentPersistence) => {
                    events.send("stored").unwrap();
                    if handoff == Handoff::Interrupt {
                        return Err(crate::DfsError::Network {
                            message: "lost request between content sync and publication".into(),
                        });
                    }
                    handoff == Handoff::Rename
                }
                ("conflict", Point::InlineWriteClaimPending) => {
                    events.send("conflict waiting").unwrap();
                    false
                }
                _ => false,
            };
            if pause {
                proceed
                    .lock()
                    .unwrap()
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .unwrap();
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
    let decode = |response: sinomo_core::network::ObjectRpcResult| {
        runtime.spawn(async move {
            let reply: crate::DfsMessageResponse = response
                .into_materialized_value_response(64 * 1024)
                .await
                .unwrap()
                .decode_body()
                .unwrap();
            reply
                .outbound_messages
                .into_iter()
                .find_map(|m| match m.message {
                    crate::DfsNetworkMessage::NamespaceResponse(answer) => Some(answer),
                    _ => None,
                })
                .unwrap()
        })
    };
    let observe = || {
        observed
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap()
    };
    let complete = |message: &crate::DfsMessageCommand| {
        let response = runtime.block_on(rpc(message)).unwrap();
        runtime.block_on(decode(response)).unwrap()
    };
    let write = runtime.spawn(rpc(&original));
    assert_eq!(observe(), "command");
    assert_eq!(observe(), "plan");
    // Poll a real competing admission while the first pass holds this lane.
    // Its turn is queued before execution checks for contention.
    let mut waiter = Box::pin(scheduler.admit(&scope));
    runtime.block_on(std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(waiter.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    }));
    resume.send(()).unwrap();
    assert_eq!(observe(), "yielded");
    assert_eq!(observe(), "store");
    let lane = runtime.block_on(async {
        tokio::time::timeout_at(deadline.into(), waiter)
            .await
            .unwrap()
            .unwrap()
    });
    drop(lane);
    if handoff == Handoff::Interrupt {
        assert_eq!(observe(), "stored");
        assert!(runtime.block_on(write).unwrap().is_err());
        drop(hook);
        assert_eq!(
            client.posix_read_file_distributed(PATH).unwrap(),
            b"original"
        );
        // A different body must not steal the ID, including when its
        // size causes the transport to use the attachment path.
        let call = crate::message_transport::routed_call_with_content({
            let mut message = large.routed_message;
            let crate::DfsNetworkMessage::NamespaceRequest(ns) = &mut message.message else {
                unreachable!()
            };
            let crate::DfsNamespaceOperation::WriteFile { bytes, .. } = &mut ns.operation else {
                unreachable!()
            };
            *bytes = crate::protocol::DfsOwnerWriteContent::Inline(vec![6; 70 * 1024].into());
            message
        })
        .unwrap();
        large.routed_message = call.message;
        let attachment = call.attachment.unwrap();
        let head = crate::body_rpc::encode_dfs_attachment_message_rpc_request(
            &crate::dfs_message_rpc_request(&large).unwrap(),
            large,
            attachment.descriptor,
        )
        .unwrap();
        let response = runtime
            .block_on(native.rpc_result_future(
                caller,
                primary,
                sinomo_core::network::ObjectRpcCall::new(head, attachment.source),
                deadline.saturating_duration_since(Instant::now()),
            ))
            .unwrap();
        let attachment_rejection = runtime.block_on(decode(response)).unwrap();
        for rejected in [attachment_rejection, complete(&changed)] {
            assert!(
                matches!(
                    rejected.result,
                    crate::DfsNamespaceResult::Rejected {
                        posix_error: Some(crate::DfsNamespacePosixError::Conflict { .. }),
                        ..
                    }
                ),
                "{rejected:?}"
            );
        }
        assert_eq!(complete(&retry).result, crate::DfsNamespaceResult::Applied);
        assert_eq!(
            client.posix_read_file_distributed(PATH).unwrap(),
            vec![1; 4096]
        );
        drop((client, scheduler));
        native.close().unwrap();
        return;
    }
    if handoff == Handoff::Rename {
        // The binding is durable but the worker no longer holds the lane.
        // Move the original file before the write can reuse its plan.
        assert_eq!(observe(), "stored");
        const MOVED: &str = "/services/inline-preparation-moved";
        client.posix_rename(PATH, MOVED).unwrap();
        resume.send(()).unwrap();
        let rejected = runtime
            .block_on(decode(runtime.block_on(write).unwrap().unwrap()))
            .unwrap();
        assert_eq!(rejected.request_id, "overwrite");
        assert!(
            matches!(
                rejected.result,
                crate::DfsNamespaceResult::Rejected {
                    posix_error: Some(crate::DfsNamespacePosixError::Conflict { .. }),
                    ..
                }
            ),
            "{rejected:?}"
        );
        drop(hook);
        assert_eq!(
            client.posix_read_file_distributed(MOVED).unwrap(),
            b"original"
        );
        assert!(matches!(
            client.posix_stat_distributed(PATH),
            Err(crate::DfsPosixError::NotFound { .. })
        ));
        drop((client, scheduler));
        native.close().unwrap();
        return;
    }
    let rival = runtime.spawn(rpc(&conflict));
    assert_eq!(observe(), "conflict waiting");
    let other = complete(&independent);
    assert_eq!(other.request_id, "another");
    assert_eq!(other.result, crate::DfsNamespaceResult::Applied);
    assert!(!write.is_finished() && !rival.is_finished());
    resume.send(()).unwrap();
    let answer = runtime
        .block_on(decode(runtime.block_on(write).unwrap().unwrap()))
        .unwrap();
    assert_eq!(answer.request_id, "overwrite");
    assert_eq!(answer.result, crate::DfsNamespaceResult::Applied);
    let rejected = runtime
        .block_on(decode(runtime.block_on(rival).unwrap().unwrap()))
        .unwrap();
    assert_eq!(rejected.request_id, "overwrite");
    assert!(
        matches!(
            rejected.result,
            crate::DfsNamespaceResult::Rejected {
                posix_error: Some(crate::DfsNamespacePosixError::Conflict { .. }),
                ..
            }
        ),
        "{rejected:?}"
    );
    assert_eq!(
        observed.try_iter().collect::<Vec<_>>(),
        ["stored", "publish"]
    );
    drop(hook);
    assert_eq!(
        client.posix_read_file_distributed(PATH).unwrap(),
        vec![1; 4096]
    );
    assert_eq!(
        client.posix_read_file_distributed(OTHER).unwrap(),
        vec![3; 4096]
    );
    drop((client, scheduler));
    native.close().unwrap();
}

use super::*;
use crate::{
    DfsNamespaceOperation, DfsNamespaceResult, DfsNetworkMessage, DfsPosixCoordinationResult,
    DfsPreparedOperationStatus,
};
use std::sync::mpsc;

#[test]
fn concurrent_inline_creates_in_different_directories_publish_independently() {
    creates(
        "inline-independent-dirs",
        ["/services/left", "/services/right"],
    );
}

#[test]
fn concurrent_inline_sibling_creates_share_the_parent_handoff_and_replay_exact_results() {
    creates("inline-siblings", ["/services/left"; 2]);
}

#[test]
fn concurrent_inline_third_sibling_plans_after_the_first_parent_handoff() {
    creates("inline-three-siblings", ["/services/left"; 3]);
}

fn creates<const N: usize>(name: &str, dirs: [&str; N]) {
    let siblings = dirs[0] == dirs[1];
    let indices: [usize; N] = std::array::from_fn(|i| i);
    let (native, owner, shard) =
        crate::test_support::current_native_metadata_service(name, 3, "/services").unwrap();
    drop(owner);
    let (mut native, shard) = crate::control_plane::switch_services(native, shard, Some((2, 3)));
    crate::control_plane::raise_n(&native, &shard, 2);
    let primary = &shard.primary_node_id;
    let caller = &shard.replica_node_ids[0];
    let member = &shard.replica_node_ids[1];
    let runtime = native.runtime_handle();
    let data = native.data_dir(primary);
    let mut client = native.client(caller).unwrap();
    for dir in dirs {
        client.posix_mkdir_all(dir).unwrap();
    }
    let parents = dirs.map(|path| client.posix_stat_distributed(path).unwrap());
    let paths = indices.map(|i| format!("{}/{}", dirs[i], ["one", "two", "three"][i]));
    let ids = ["birth-a", "birth-b", "birth-c"];
    let objects =
        indices.map(|i| crate::intent::stable_create_object_id(caller, &paths[i], ids[i]));
    let operations = indices.map(|i| {
        format!(
            "write:{}",
            crate::intent::stable_write_intent_id(caller, &objects[i], ids[i])
        )
    });
    let messages = indices.map(|i| {
        let (request, _) = client
            .prepare_routed_namespace_request(
                ids[i],
                shard.file_system_id.clone(),
                primary,
                DfsNamespaceOperation::WriteFile {
                    path: paths[i].clone(),
                    bytes: crate::protocol::DfsOwnerWriteContent::Inline(
                        vec![i as u8 + 1; 4096].into(),
                    ),
                    expected: None,
                },
                false,
                false,
            )
            .unwrap();
        let frame = 1 + i as u64;
        crate::DfsMessageCommand {
            request_id: ids[i].into(),
            routed_message: crate::routes::build_dfs_routed_message(
                caller,
                primary,
                frame,
                frame,
                DfsNetworkMessage::NamespaceRequest(request),
            ),
        }
    });
    let scheduler = daemon_dfs_mutation_scheduler(data).unwrap();
    assert!(scheduler.concurrent_inline_enabled());
    let pause = |i: usize| {
        let (arrived, held) = mpsc::channel();
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        native.install_fault(crate::test_runtime::FaultRule {
            source: Some(primary.clone()),
            target: Some(member.clone()),
            route: None,
            call_id: None,
            origin: None,
            remaining_hits: 32,
            action: crate::test_runtime::FaultAction::PauseAuthorityReply {
                operation_id: operations[i].clone(),
                reached: arrived,
                gate: gate.clone(),
            },
        });
        (gate, held)
    };
    let (gate, held) = pause(0);
    let sibling_gate = siblings.then(|| pause(1));
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    let remaining = || deadline.saturating_duration_since(Instant::now());
    let rpc = |i: usize, retry: bool| {
        let mut msg = messages[i].clone();
        if retry {
            msg.request_id.push_str("-retry");
            msg.routed_message.frame_id += 10;
            msg.routed_message.message_id += 10;
        }
        native.rpc_result_future(
            caller,
            primary,
            sinomo_core::network::ObjectRpcCall::value(
                crate::dfs_message_rpc_request(&msg).unwrap(),
            ),
            remaining(),
        )
    };
    let receipt = |i: usize, response: Result<sinomo_core::network::ObjectRpcResult, String>| {
        let reply: crate::DfsMessageResponse = runtime
            .block_on(
                response
                    .unwrap()
                    .into_materialized_value_response(64 * 1024),
            )
            .unwrap()
            .decode_body()
            .unwrap();
        let answer = reply
            .outbound_messages
            .into_iter()
            .find_map(|m| match m.message {
                DfsNetworkMessage::NamespaceResponse(answer) => Some(answer),
                _ => None,
            })
            .unwrap();
        assert_eq!(answer.request_id, ids[i]);
        assert_eq!(answer.result, DfsNamespaceResult::Applied, "{answer:?}");
        let Some(DfsPosixCoordinationResult::FileWritten(value)) = answer.posix_coordination_result
        else {
            panic!("missing exact file receipt")
        };
        assert_eq!(value.object_id, objects[i].as_str());
        assert_eq!(
            value.version,
            crate::intent::stable_write_target_version(caller, &objects[i], ids[i]).as_str()
        );
        value
    };
    let a = runtime.spawn(rpc(0, false));
    held.recv_timeout(remaining())
        .expect("first create reached the actual receiver");
    let (stored, ready) = mpsc::channel();
    let (paired, pair) = mpsc::channel();
    let (third, next) = mpsc::channel();
    let (parked, waiting_for_parent) = mpsc::channel();
    let hook = install_daemon_dfs_pre_dispatch_test_hook(
        data,
        Arc::new(move |point, message, _| {
            match (message.map(|m| m.request_id.as_str()), point) {
                (Some("mkdir"), DaemonDfsPreDispatchTestPoint::InlineWriteClaimPending) => {
                    let _ = parked.send(());
                }
                (Some("birth-b"), DaemonDfsPreDispatchTestPoint::AfterInlineContentPersistence) => {
                    let _ = stored.send(());
                }
                (Some("birth-c"), DaemonDfsPreDispatchTestPoint::InlineWriteClaimPending) => {
                    let _ = third.send("waiting");
                }
                (Some("birth-c"), DaemonDfsPreDispatchTestPoint::AfterInlineContentPersistence) => {
                    let _ = third.send("stored");
                }
                (
                    Some(id @ ("birth-a" | "birth-b")),
                    DaemonDfsPreDispatchTestPoint::BeforeExecute { .. },
                ) if siblings => {
                    let notify = paired.clone();
                    let id = id.to_owned();
                    crate::inline_preparation::AFTER_GROUP_SYNC.with(|slot| {
                        *slot.borrow_mut() = Some(Box::new(move || {
                            let _ = notify.send(id);
                        }))
                    });
                }
                (
                    Some("birth-a" | "birth-b"),
                    DaemonDfsPreDispatchTestPoint::AfterReport { .. },
                ) if siblings => {
                    crate::inline_preparation::AFTER_GROUP_SYNC
                        .with(|slot| slot.borrow_mut().take());
                }
                _ => {}
            }
            Ok(())
        }),
    );
    // An ordinary mutation of a different name still updates A's
    // resolved parent. It must wait without attempting to finish A on
    // the shard, including while B stores its own independent binding.
    let mut mkdir = messages[0].clone();
    mkdir.request_id = "mkdir".into();
    mkdir.routed_message.frame_id = 50;
    mkdir.routed_message.message_id = 50;
    let DfsNetworkMessage::NamespaceRequest(ns) = &mut mkdir.routed_message.message else {
        unreachable!()
    };
    ns.request_id = "mkdir".into();
    ns.operation = DfsNamespaceOperation::Mkdir {
        path: format!("{}/barrier", dirs[0]),
    };
    let other = runtime.spawn(native.rpc_result_future(
        caller,
        primary,
        sinomo_core::network::ObjectRpcCall::value(crate::dfs_message_rpc_request(&mkdir).unwrap()),
        remaining(),
    ));
    waiting_for_parent
        .recv_timeout(remaining())
        .expect("mkdir waits on the same parent");
    let b = runtime.spawn(rpc(1, false));
    ready
        .recv_timeout(remaining())
        .expect("second create stored its own bytes");
    assert!(!other.is_finished());
    other.abort();
    assert!(matches!(runtime.block_on(other), Err(error) if error.is_cancelled()));
    let results = if siblings {
        let c = (N == 3).then(|| {
            let c = runtime.spawn(rpc(2, false));
            assert_eq!(next.recv_timeout(remaining()).unwrap(), "waiting");
            c
        });
        let store = native.node_metadata(primary).unwrap();
        assert!(store.get_object(&objects[0]).unwrap().is_none());
        assert!(store.get_object(&objects[1]).unwrap().is_none());
        assert_eq!(
            store
                .get_object(&parents[0].object_id)
                .unwrap()
                .unwrap()
                .version,
            parents[0].version
        );
        assert!(
            store
                .prepared_operation_record(&operations[1])
                .unwrap()
                .is_none()
        );
        assert!(!a.is_finished() && !b.is_finished());
        drop(store);
        gate.add_permits(32);
        let a = receipt(0, runtime.block_on(a).unwrap());
        let (second, waiting) = sibling_gate.unwrap();
        waiting
            .recv_timeout(remaining())
            .expect("the sibling required its own peer exchange");
        assert!(!b.is_finished());
        assert_eq!(pair.try_recv().unwrap(), ids[0]);
        if c.is_some() {
            assert_eq!(next.recv_timeout(remaining()).unwrap(), "stored");
        }
        let view = native.node_metadata(primary).unwrap();
        let first = view
            .prepared_operation_record(&operations[0])
            .unwrap()
            .unwrap();
        let next = view
            .prepared_operation_record(&operations[1])
            .unwrap()
            .unwrap();
        assert_eq!(first.status, DfsPreparedOperationStatus::Committed);
        assert_eq!(next.status, DfsPreparedOperationStatus::Prepared);
        assert!(view.get_object(&objects[0]).unwrap().is_some());
        assert!(view.get_object(&objects[1]).unwrap().is_none());
        let intermediate = view.get_object(&parents[0].object_id).unwrap().unwrap();
        assert!(first.transaction.objects.contains(&intermediate));
        assert!(
            view.get_namespace_request_receipt(caller, ids[1])
                .unwrap()
                .is_none()
        );
        drop(view);
        second.add_permits(32);
        let b = receipt(1, runtime.block_on(b).unwrap());
        let mut results = vec![a, b];
        if let Some(c) = c {
            assert_eq!(pair.try_recv().unwrap(), ids[1]);
            results.push(receipt(2, runtime.block_on(c).unwrap()));
        }
        results
    } else {
        let b = receipt(1, runtime.block_on(b).unwrap());
        assert_eq!(
            client.posix_read_file_distributed(&paths[1]).unwrap(),
            vec![2; 4096]
        );
        assert!(!a.is_finished());
        assert!(matches!(
            client.posix_stat_distributed(&paths[0]),
            Err(crate::DfsPosixError::NotFound { .. })
        ));
        let store = native.node_metadata(primary).unwrap();
        assert_eq!(
            store
                .prepared_operation_record(&operations[0])
                .unwrap()
                .unwrap()
                .status,
            DfsPreparedOperationStatus::Prepared
        );
        assert!(store.get_object(&objects[0]).unwrap().is_none());
        drop(store);
        gate.add_permits(32);
        vec![receipt(0, runtime.block_on(a).unwrap()), b]
    };
    drop(hook);
    let records = indices.map(|i| {
        native
            .node_metadata(primary)
            .unwrap()
            .prepared_operation_record(&operations[i])
            .unwrap()
            .unwrap()
    });
    let touched = indices.map(|i| {
        records[i]
            .transaction
            .objects
            .iter()
            .find(|o| o.object_id == parents[i].object_id)
            .unwrap()
    });
    assert_eq!(results.len(), N);
    for (i, result) in results.iter().enumerate() {
        assert_eq!(records[i].status, DfsPreparedOperationStatus::Committed);
        let expected_parent = if i > 0 && siblings {
            &touched[i - 1].version
        } else {
            &parents[i].version
        };
        assert!(
            records[i]
                .expected_object_versions
                .iter()
                .any(|e| e.object_id == parents[i].object_id
                    && e.expected_version.as_ref() == Some(expected_parent))
        );
        assert_eq!(&receipt(i, runtime.block_on(rpc(i, true))), result);
        assert_eq!(
            client.posix_read_file_distributed(&paths[i]).unwrap(),
            vec![i as u8 + 1; 4096]
        );
        let parent = client.posix_stat_distributed(dirs[i]).unwrap();
        assert_ne!(parent.version, parents[i].version);
        assert_eq!(parent.link_count, parents[i].link_count);
        assert_eq!(
            parent.version,
            touched[if siblings { N - 1 } else { i }].version
        );
        assert!(parent.modified_at_unix_nanos > parents[i].modified_at_unix_nanos);
    }
    if siblings {
        for i in 1..N {
            assert_eq!(
                records[i - 1].committed_entry.as_ref().unwrap().sequence + 1,
                records[i].digest.prepare_sequence
            );
            assert!(touched[i].modified_at_unix_nanos > touched[i - 1].modified_at_unix_nanos);
        }
    }
    drop((client, scheduler));
    native.clear_faults();
    native.stop_node(primary).unwrap();
    native.reopen_node(primary.clone()).unwrap();
    native
        .wait_published_configuration_current(primary)
        .unwrap();
    let mut fresh = native.client(caller).unwrap();
    for (i, mut message) in messages.into_iter().enumerate() {
        message.request_id.push_str("-reopened");
        message.routed_message.frame_id += 20;
        message.routed_message.message_id += 20;
        let result = runtime.block_on(native.rpc_result_future(
            caller,
            primary,
            sinomo_core::network::ObjectRpcCall::value(
                crate::dfs_message_rpc_request(&message).unwrap(),
            ),
            sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
        ));
        assert_eq!(receipt(i, result), results[i]);
        let parent = fresh.posix_stat_distributed(dirs[i]).unwrap();
        assert_eq!(
            parent.version,
            touched[if siblings { N - 1 } else { i }].version
        );
        assert_eq!(
            fresh.posix_read_file_distributed(&paths[i]).unwrap(),
            vec![i as u8 + 1; 4096]
        );
    }
    drop(fresh);
    native.close().unwrap();
}

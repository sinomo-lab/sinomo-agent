include!("../src/root.rs");

use crate::internal::*;
use std::io::Write;

#[cfg(test)]
#[path = "kv/cluster_hardening.rs"]
mod cluster_hardening;
#[cfg(test)]
#[path = "kv/power_loss.rs"]
mod power_loss;

#[cfg(test)]
mod tests {
    use super::raft::validate_cluster_kv_txn_compact_commit_response;
    use super::*;

    static OBJECT_FILE_WRITE_MARK_CACHE_TEST_MUTEX: std::sync::Mutex<()> =
        std::sync::Mutex::new(());
    static KV_READ_CACHE_TEST_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
    struct TestRecord {
        name: String,
        count: u64,
    }

    #[test]
    fn cluster_kv_rpc_routes_group_storage_routes() {
        assert_eq!(CLUSTER_KV_RPC_CATEGORY, "cluster.kv");
        assert!(CLUSTER_KV_RPC_ROUTES.contains(&CLUSTER_KV_LOCAL_SNAPSHOT_ROUTE));
        assert!(CLUSTER_KV_RPC_ROUTES.contains(&CLUSTER_KV_LOCAL_ENTRY_ROUTE));
        assert!(CLUSTER_KV_RPC_ROUTES.contains(&CLUSTER_KV_TXN_ROUTE));
        for route in CLUSTER_KV_LOCAL_READ_WATCH_ROUTES
            .iter()
            .copied()
            .chain([CLUSTER_KV_WATCH_EVENTS_ROUTE])
        {
            assert!(CLUSTER_KV_RPC_ROUTES.contains(&route));
        }
        assert_eq!(
            CLUSTER_KV_RPC_ROUTE_METADATA.len(),
            CLUSTER_KV_RPC_ROUTES.len()
        );
        assert_eq!(
            CLUSTER_KV_RPC_ROUTE_POLICIES.len(),
            CLUSTER_KV_RPC_ROUTES.len()
        );
        for (index, route) in CLUSTER_KV_RPC_ROUTES.iter().copied().enumerate() {
            assert_eq!(
                CLUSTER_KV_RPC_ROUTE_METADATA[index],
                (route, CLUSTER_KV_RPC_CATEGORY)
            );
            let policy = CLUSTER_KV_RPC_ROUTE_POLICIES[index];
            assert_eq!(policy.route, route);
            assert_eq!(policy.category, CLUSTER_KV_RPC_CATEGORY);
            assert_eq!(cluster_kv_rpc_route_policy(route).copied(), Some(policy));
        }
        assert_eq!(
            cluster_kv_rpc_route_policy(CLUSTER_KV_LOCAL_SNAPSHOT_ROUTE)
                .expect("snapshot policy")
                .auth,
            ClusterKvRouteAuth::Authenticated
        );
        assert_eq!(
            cluster_kv_rpc_route_policy(CLUSTER_KV_TXN_ROUTE)
                .expect("txn policy")
                .required_capabilities,
            [CLUSTER_KV_WRITE_CAPABILITY]
        );
        assert_eq!(
            cluster_kv_rpc_route_policy(CLUSTER_KV_LOCAL_ENTRY_ROUTE)
                .expect("entry policy")
                .required_capabilities,
            [CLUSTER_KV_READ_CAPABILITY]
        );
        assert_eq!(
            cluster_kv_rpc_route_policy(CLUSTER_KV_LOCAL_RANGE_PREFIX_ROUTE)
                .expect("range policy")
                .required_capabilities,
            [CLUSTER_KV_READ_CAPABILITY]
        );
        for route in [
            CLUSTER_KV_AUTHORITATIVE_SNAPSHOT_ROUTE,
            CLUSTER_KV_AUTHORITATIVE_ENTRY_ROUTE,
            CLUSTER_KV_AUTHORITATIVE_ENTRIES_ROUTE,
            CLUSTER_KV_AUTHORITATIVE_RANGE_PREFIX_ROUTE,
            CLUSTER_KV_AUTHORITATIVE_WATCH_START_ROUTE,
        ] {
            assert_eq!(
                cluster_kv_rpc_route_policy(route)
                    .expect("authoritative read policy")
                    .auth,
                ClusterKvRouteAuth::LocalOrClusterMember
            );
        }
        assert!(!CLUSTER_KV_LOCAL_READ_WATCH_ROUTES.contains(&CLUSTER_KV_TXN_ROUTE));
    }

    #[test]
    fn cluster_kv_raft_config_helpers_report_roles_and_voters() {
        let voter = NodeId::from_legacy_named("node_config_voter").expect("voter");
        let learner = NodeId::from_legacy_named("node_config_learner").expect("learner");
        let non_voting = NodeId::from_legacy_named("node_config_non_voting").expect("non-voting");
        let missing = NodeId::from_legacy_named("node_config_missing").expect("missing");
        let config = ClusterKvRaftConfigRecord {
            cluster_id: Id::from_legacy_named("cluster_config").expect("cluster"),
            term: 3,
            kv_revision: 9,
            voters: vec![voter.clone()],
            learners: vec![learner.clone()],
            non_voting: vec![non_voting.clone()],
            updated_at: OffsetDateTime::now_utc(),
        };

        assert_eq!(
            cluster_kv_raft_config_member_role(&config, &voter),
            Some(ClusterMemberRole::Voter)
        );
        assert_eq!(
            cluster_kv_raft_config_member_role(&config, &learner),
            Some(ClusterMemberRole::Learner)
        );
        assert_eq!(
            cluster_kv_raft_config_member_role(&config, &non_voting),
            Some(ClusterMemberRole::NonVoting)
        );
        assert_eq!(cluster_kv_raft_config_member_role(&config, &missing), None);

        let mut store = InProcessKvStore::new();
        store
            .put_serde(cluster_kv_raft_config_key(), &config, None)
            .expect("store config");
        assert!(cluster_kv_store_member_is_raft_voter(&store, &voter).expect("voter check"));
        assert!(!cluster_kv_store_member_is_raft_voter(&store, &learner).expect("learner check"));
        assert!(!cluster_kv_store_member_is_raft_voter(&store, &missing).expect("missing check"));
    }

    #[test]
    fn cluster_raft_config_rejects_direct_and_transactional_leases() {
        let lease_id = LeaseId(41);
        let mut store = InProcessKvStore::new();
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id,
                ttl_ticks: 10,
            })
            .expect("grant test lease");
        let leased_config = || KvOp::Put {
            key: cluster_kv_raft_config_key(),
            value: b"must-remain-durable".to_vec(),
            lease_id: Some(lease_id),
        };

        for command in [
            KvCommand::Op(leased_config()),
            KvCommand::Txn(KvTxn {
                compares: Vec::new(),
                success: vec![leased_config()],
                failure: Vec::new(),
            }),
            KvCommand::Txn(KvTxn {
                compares: vec![KvCompare::Exists {
                    key: "/missing".to_string(),
                }],
                success: Vec::new(),
                failure: vec![leased_config()],
            }),
        ] {
            let error = store
                .preflight_apply_command(&command)
                .expect_err("selected leased config mutation must fail preflight");
            assert!(matches!(error, KvError::InvalidRaftConfigTransition { .. }));

            let error = store
                .apply_command_with_response(command)
                .expect_err("leased config mutation must fail at apply/replay too");
            assert!(matches!(error, KvError::InvalidRaftConfigTransition { .. }));
            assert!(store.get(&cluster_kv_raft_config_key()).is_none());
        }
    }

    #[test]
    fn snapshot_restore_rejects_leased_cluster_raft_config() {
        let lease_id = LeaseId(42);
        let snapshot = KvSnapshot {
            revision: KvRevision(1),
            compacted_revision: KvRevision::ZERO,
            entries: vec![KvEntry {
                key: cluster_kv_raft_config_key(),
                value: b"legacy-invalid-membership".to_vec(),
                create_revision: KvRevision(1),
                modify_revision: KvRevision(1),
                version: KvVersion(1),
                lease_id: Some(lease_id),
            }],
            leases: vec![KvLease::new(lease_id, 10)],
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };

        assert!(matches!(
            InProcessKvStore::restore(snapshot),
            Err(KvError::InvalidRaftConfigTransition { .. })
        ));
    }

    #[test]
    fn cluster_kv_raft_config_transition_matches_bounded_model_cases() {
        let cluster_id = Id::from_legacy_named("cluster_config_transition_model").expect("cluster");
        let voter_a = NodeId::from_legacy_named("node_config_transition_a").expect("voter a");
        let voter_b = NodeId::from_legacy_named("node_config_transition_b").expect("voter b");
        let voter_c = NodeId::from_legacy_named("node_config_transition_c").expect("voter c");
        let config = |voters: Vec<NodeId>, learners: Vec<NodeId>, non_voting: Vec<NodeId>| {
            ClusterKvRaftConfigRecord {
                cluster_id: cluster_id.clone(),
                term: 3,
                kv_revision: 9,
                voters,
                learners,
                non_voting,
                updated_at: OffsetDateTime::now_utc(),
            }
        };

        let learner_base = config(vec![voter_a.clone()], vec![voter_b.clone()], Vec::new());
        let learner_promoted = config(
            vec![voter_a.clone(), voter_b.clone()],
            Vec::new(),
            Vec::new(),
        );
        validate_cluster_kv_raft_config_transition(&learner_base, &learner_promoted)
            .expect("committed learner promotion");

        let non_voting_base = config(vec![voter_a.clone()], Vec::new(), vec![voter_b.clone()]);
        validate_cluster_kv_raft_config_transition(&non_voting_base, &learner_promoted)
            .expect("committed non-voting promotion");

        let direct_base = config(vec![voter_a.clone()], Vec::new(), Vec::new());
        assert!(
            validate_cluster_kv_raft_config_transition(&direct_base, &learner_promoted).is_err(),
            "a new voter must first be committed as learner or non-voting"
        );

        let two_additions_base = config(
            vec![voter_a.clone()],
            vec![voter_b.clone()],
            vec![voter_c.clone()],
        );
        let two_additions = config(
            vec![voter_a.clone(), voter_b.clone(), voter_c.clone()],
            Vec::new(),
            Vec::new(),
        );
        assert!(
            validate_cluster_kv_raft_config_transition(&two_additions_base, &two_additions)
                .is_err(),
            "one committed config change may add at most one voter"
        );

        let three_voters = config(
            vec![voter_a.clone(), voter_b.clone(), voter_c],
            Vec::new(),
            Vec::new(),
        );
        let two_voters = config(vec![voter_a.clone(), voter_b], Vec::new(), Vec::new());
        validate_cluster_kv_raft_config_transition(&three_voters, &two_voters)
            .expect("three-to-two voter shrink retains old and new quorum overlap");

        let one_voter = config(vec![voter_a], Vec::new(), Vec::new());
        assert!(
            validate_cluster_kv_raft_config_transition(&two_voters, &one_voter).is_err(),
            "two-to-one voter shrink loses the old quorum overlap"
        );
    }

    #[test]
    fn cluster_kv_raft_config_transition_enforces_quorum_intersection_inequality() {
        let cluster_id =
            Id::from_legacy_named("cluster_config_transition_overlap").expect("cluster");
        let voters = ["a", "b", "c", "d", "e", "f"].map(|suffix| {
            NodeId::from_legacy_named(format!("node_config_transition_overlap_{suffix}"))
                .expect("voter")
        });
        let config = |voters: Vec<NodeId>| ClusterKvRaftConfigRecord {
            cluster_id: cluster_id.clone(),
            term: 3,
            kv_revision: 9,
            voters,
            learners: Vec::new(),
            non_voting: Vec::new(),
            updated_at: OffsetDateTime::now_utc(),
        };

        let five_voters = config(voters[..5].to_vec());
        let three_voters = config(voters[..3].to_vec());
        let error = validate_cluster_kv_raft_config_transition(&five_voters, &three_voters)
            .expect_err("five-to-three shrink permits disjoint old and new quorums");
        assert!(
            error
                .to_string()
                .contains("guarantee every old/new quorum overlaps"),
            "unexpected transition error: {error}"
        );

        // This is intentionally the exact intersection inequality rather than a
        // blanket one-removal cap: 4 + 3 > 6, so every old quorum in a six-voter
        // configuration intersects every new quorum after a six-to-four shrink.
        let six_voters = config(voters.to_vec());
        let four_voters = config(voters[..4].to_vec());
        validate_cluster_kv_raft_config_transition(&six_voters, &four_voters)
            .expect("six-to-four shrink preserves universal quorum intersection");
    }

    #[test]
    fn raft_config_change_lifecycle_requires_catch_up_before_learner_promotion() {
        let voter = NodeId::from_legacy_named("node_config_lifecycle_voter").expect("voter");
        let learner = NodeId::from_legacy_named("node_config_lifecycle_learner").expect("learner");
        let now = OffsetDateTime::now_utc();
        let current = ClusterKvRaftConfigRecord {
            cluster_id: Id::from_legacy_named("cluster_config_lifecycle").expect("cluster"),
            term: 4,
            kv_revision: 12,
            voters: vec![voter],
            learners: vec![learner.clone()],
            non_voting: Vec::new(),
            updated_at: now,
        };
        let mut change = begin_cluster_kv_raft_config_change(
            &current,
            Id::generate(),
            ClusterKvRaftConfigChangeKind::PromoteLearner,
            learner.clone(),
            Some(40),
            now,
        )
        .expect("plan learner promotion");
        assert_eq!(change.phase, ClusterKvRaftConfigChangePhase::CatchingUp);
        assert!(
            apply_cluster_kv_raft_config_change(&current, &change, 5, KvRevision(13), now).is_err(),
            "promotion cannot commit before catch-up evidence"
        );
        assert!(
            record_cluster_kv_raft_catch_up_proof(
                &mut change,
                ClusterKvRaftCatchUpProof {
                    node_id: learner.clone(),
                    term: 5,
                    required_log_index: 40,
                    observed_match_index: 39,
                    observed_at: now,
                },
            )
            .is_err(),
            "a lagging learner is not promotion-ready"
        );
        record_cluster_kv_raft_catch_up_proof(
            &mut change,
            ClusterKvRaftCatchUpProof {
                node_id: learner.clone(),
                term: 5,
                required_log_index: 40,
                observed_match_index: 40,
                observed_at: now,
            },
        )
        .expect("record sufficient catch-up proof");
        assert_eq!(change.phase, ClusterKvRaftConfigChangePhase::ReadyToCommit);
        let promoted =
            apply_cluster_kv_raft_config_change(&current, &change, 5, KvRevision(13), now)
                .expect("apply learner promotion");
        assert!(promoted.voters.contains(&learner));
        assert!(!promoted.learners.contains(&learner));

        finish_cluster_kv_raft_config_change(
            &mut change,
            true,
            ClusterKvRaftConfigChangeEvidence {
                detail: "promotion committed by current-term quorum".to_string(),
                term: 5,
                log_index: 41,
                revision: KvRevision(13),
                observed_at: now,
            },
        )
        .expect("finish config change");
        assert_eq!(change.phase, ClusterKvRaftConfigChangePhase::Committed);
    }

    #[test]
    fn raft_peer_progress_hints_round_trip_and_clear() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-peer-progress");
        let paths = ClusterKvPaths::new(&root);
        let peer = NodeId::from_legacy_named("node_peer_progress").expect("peer");
        let progress = ClusterKvRaftPeerProgress {
            peer_node_id: peer,
            term: 6,
            next_index: 18,
            match_index: 17,
            last_accepted_index: 17,
            observed_at: OffsetDateTime::now_utc(),
        };
        record_cluster_kv_raft_peer_progress(&paths, progress.clone()).expect("record progress");
        assert_eq!(
            read_cluster_kv_raft_peer_progress(&paths).expect("read progress"),
            vec![progress]
        );
        clear_cluster_kv_raft_peer_progress(&paths).expect("clear progress");
        assert!(
            read_cluster_kv_raft_peer_progress(&paths)
                .expect("read cleared progress")
                .is_empty()
        );
    }

    #[test]
    fn raft_peer_progress_next_index_hint_discards_missing_stale_and_corrupt_state() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-peer-progress-consumption");
        let paths = ClusterKvPaths::new(&root);
        let peer = NodeId::from_legacy_named("node_peer_progress_consumption").expect("peer");
        let now = OffsetDateTime::now_utc();

        assert_eq!(
            cluster_kv_raft_peer_progress_next_index_hint(&paths, &peer, 7, 12),
            None
        );

        record_cluster_kv_raft_peer_progress(
            &paths,
            ClusterKvRaftPeerProgress {
                peer_node_id: peer.clone(),
                term: 6,
                next_index: 9,
                match_index: 8,
                last_accepted_index: 8,
                observed_at: now,
            },
        )
        .expect("record stale progress");
        assert_eq!(
            cluster_kv_raft_peer_progress_next_index_hint(&paths, &peer, 7, 12),
            None
        );

        record_cluster_kv_raft_peer_progress(
            &paths,
            ClusterKvRaftPeerProgress {
                peer_node_id: peer.clone(),
                term: 7,
                next_index: 10,
                match_index: 8,
                last_accepted_index: 8,
                observed_at: now,
            },
        )
        .expect("record inconsistent progress");
        assert_eq!(
            cluster_kv_raft_peer_progress_next_index_hint(&paths, &peer, 7, 12),
            None
        );

        record_cluster_kv_raft_peer_progress(
            &paths,
            ClusterKvRaftPeerProgress {
                peer_node_id: peer.clone(),
                term: 7,
                next_index: 9,
                match_index: 8,
                last_accepted_index: 8,
                observed_at: now,
            },
        )
        .expect("record valid progress");
        assert_eq!(
            cluster_kv_raft_peer_progress_next_index_hint(&paths, &peer, 7, 12),
            Some(9)
        );
        let loaded = read_cluster_kv_raft_peer_progress(&paths).expect("load progress once");
        assert_eq!(
            cluster_kv_raft_peer_progress_next_index_hint_from_records(&loaded, &peer, 7, 12),
            Some(9)
        );
        assert_eq!(
            cluster_kv_raft_peer_progress_next_index_hint_from_records(&loaded, &peer, 8, 12),
            None,
            "an already-loaded ledger still rejects stale-term hints"
        );

        std::fs::write(&paths.raft_peer_progress, b"not a sinomo object")
            .expect("corrupt soft progress ledger");
        assert_eq!(
            cluster_kv_raft_peer_progress_next_index_hint(&paths, &peer, 7, 12),
            None
        );
    }

    #[test]
    fn cluster_kv_rpc_payloads_encode_storage_owned_bodies() {
        let snapshot_payload =
            cluster_kv_local_snapshot_rpc_payload().expect("snapshot rpc payload");
        assert_eq!(snapshot_payload.route, CLUSTER_KV_LOCAL_SNAPSHOT_ROUTE);
        assert_eq!(snapshot_payload.category, CLUSTER_KV_RPC_CATEGORY);
        assert_eq!(
            decode_cluster_kv_local_snapshot_rpc_request_body(&snapshot_payload.body)
                .expect("snapshot request body"),
            ()
        );

        let txn = KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/rpc/payload".to_string(),
                value: b"value".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        };
        let txn_request = KvTxnRequest::new(KvRequestId::generate(), txn);
        let txn_payload = cluster_kv_txn_rpc_payload(&txn_request).expect("txn rpc payload");
        assert_eq!(txn_payload.route, CLUSTER_KV_TXN_ROUTE);
        assert_eq!(txn_payload.category, CLUSTER_KV_RPC_CATEGORY);
        assert_eq!(
            decode_cluster_kv_txn_rpc_request_body(&txn_payload.body).expect("txn request body"),
            txn_request
        );

        let snapshot = KvSnapshot {
            revision: KvRevision(7),
            compacted_revision: KvRevision::ZERO,
            entries: Vec::new(),
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };
        let local_snapshot = KvLocalRead {
            value: snapshot.clone(),
            revision: snapshot.revision,
            observed_term: 3,
            applied_index: 11,
            known_leader: None,
        };
        let snapshot_response_payload =
            cluster_kv_local_snapshot_response_rpc_payload(&local_snapshot)
                .expect("snapshot response payload");
        assert_eq!(
            snapshot_response_payload.route,
            CLUSTER_KV_LOCAL_SNAPSHOT_ROUTE
        );
        assert_eq!(snapshot_response_payload.category, CLUSTER_KV_RPC_CATEGORY);
        assert_eq!(
            decode_cluster_kv_local_snapshot_rpc_body(&snapshot_response_payload.body)
                .expect("snapshot response body"),
            local_snapshot
        );

        let txn_response = ClusterKvTxnCommitResult {
            request_id: KvRequestId::generate(),
            command_digest: KvCommandDigest([7; 32]),
            snapshot: snapshot.clone(),
            txn_response: Some(KvTxnResponse {
                succeeded: true,
                revision: KvRevision(9),
                responses: Vec::new(),
            }),
            authority: KvAuthorityProof {
                term: 3,
                commit_index: 11,
                revision: KvRevision(9),
                basis: KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 2,
                    required_quorum: 2,
                },
            },
            replayed_committed_request: false,
        };
        let txn_response_payload =
            cluster_kv_txn_response_rpc_payload(&txn_response).expect("txn response payload");
        assert_eq!(txn_response_payload.route, CLUSTER_KV_TXN_ROUTE);
        assert_eq!(txn_response_payload.category, CLUSTER_KV_RPC_CATEGORY);

        #[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
        struct LegacyClusterKvTxnRpcResponse {
            request_id: KvRequestId,
            command_digest: KvCommandDigest,
            txn_response: Option<KvTxnResponse>,
            authority: KvAuthorityProof,
            replayed_committed_request: bool,
        }
        let legacy_body = encode_cluster_kv_rpc_body(&LegacyClusterKvTxnRpcResponse {
            request_id: txn_response.request_id.clone(),
            command_digest: txn_response.command_digest,
            txn_response: txn_response.txn_response.clone(),
            authority: txn_response.authority,
            replayed_committed_request: txn_response.replayed_committed_request,
        })
        .expect("encode pre-submitted-digest response");
        assert_eq!(
            decode_cluster_kv_txn_rpc_body(&legacy_body)
                .expect("decode mixed-version transaction response")
                .submitted_command_digest,
            None,
            "new nodes must decode old authorities during a rolling upgrade"
        );
        assert_eq!(
            decode_cluster_kv_rpc_body::<LegacyClusterKvTxnRpcResponse>(&txn_response_payload.body)
                .expect("old peer decodes response with submitted digest"),
            LegacyClusterKvTxnRpcResponse {
                request_id: txn_response.request_id.clone(),
                command_digest: txn_response.command_digest,
                txn_response: txn_response.txn_response.clone(),
                authority: txn_response.authority,
                replayed_committed_request: txn_response.replayed_committed_request,
            },
            "old nodes must ignore the added response field during a rolling upgrade"
        );
        assert_eq!(
            decode_cluster_kv_txn_rpc_body(&txn_response_payload.body).expect("txn response body"),
            ClusterKvTxnRpcResponse {
                request_id: txn_response.request_id,
                submitted_command_digest: Some(txn_response.command_digest),
                command_digest: txn_response.command_digest,
                txn_response: txn_response.txn_response,
                authority: txn_response.authority,
                replayed_committed_request: txn_response.replayed_committed_request,
            }
        );

        let range_payload =
            cluster_kv_local_range_prefix_rpc_payload("/rpc/").expect("range prefix payload");
        assert_eq!(range_payload.route, CLUSTER_KV_LOCAL_RANGE_PREFIX_ROUTE);
        assert_eq!(range_payload.category, CLUSTER_KV_RPC_CATEGORY);
        assert_eq!(
            decode_cluster_kv_rpc_body::<String>(&range_payload.body).expect("range prefix body"),
            "/rpc/"
        );

        let authoritative =
            cluster_kv_authoritative_snapshot_rpc_payload().expect("authoritative payload");
        assert_eq!(authoritative.route, CLUSTER_KV_AUTHORITATIVE_SNAPSHOT_ROUTE);
        assert_eq!(
            decode_cluster_kv_authoritative_snapshot_rpc_request_body(&authoritative.body)
                .expect("authoritative request body"),
            ClusterKvAuthoritativeSnapshotRequest
        );
    }

    #[test]
    fn authoritative_range_and_watch_rpc_contracts_are_barrier_bound() {
        let snapshot = KvSnapshot {
            revision: KvRevision(7),
            compacted_revision: KvRevision::ZERO,
            entries: vec![KvEntry {
                key: "/rpc/range/value".to_string(),
                value: b"value".to_vec(),
                create_revision: KvRevision(7),
                modify_revision: KvRevision(7),
                version: KvVersion(1),
                lease_id: None,
            }],
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };
        let authority = KvAuthorityProof {
            term: 4,
            commit_index: 12,
            revision: snapshot.revision,
            basis: KvAuthorityBasis::CurrentTermQuorum {
                voter_acks: 2,
                required_quorum: 2,
            },
        };
        let authoritative = KvAuthoritativeRead {
            value: snapshot,
            authority,
        };
        let snapshot_response =
            cluster_kv_authoritative_snapshot_response_rpc_payload(&authoritative)
                .expect("authoritative snapshot response");
        assert_eq!(
            decode_cluster_kv_authoritative_snapshot_rpc_body(&snapshot_response.body)
                .expect("decode authoritative snapshot"),
            authoritative
        );
        let invalid_snapshot = KvAuthoritativeRead {
            value: authoritative.value.clone(),
            authority: KvAuthorityProof {
                revision: authoritative.authority.revision.next(),
                ..authoritative.authority
            },
        };
        let invalid_snapshot_body =
            encode_cluster_kv_rpc_body(&invalid_snapshot).expect("invalid snapshot body");
        assert!(matches!(
            decode_cluster_kv_authoritative_snapshot_rpc_body(&invalid_snapshot_body),
            Err(KvError::AuthorityUnavailable { .. })
        ));

        let range_request = cluster_kv_authoritative_range_prefix_rpc_payload("/rpc/range/")
            .expect("authoritative range request");
        assert_eq!(
            range_request.route,
            CLUSTER_KV_AUTHORITATIVE_RANGE_PREFIX_ROUTE
        );
        assert_eq!(
            decode_cluster_kv_authoritative_range_prefix_rpc_request_body(&range_request.body)
                .expect("decode range request"),
            ClusterKvAuthoritativeRangePrefixRequest {
                prefix: "/rpc/range/".to_string(),
            }
        );
        let range = project_cluster_kv_authoritative_range_prefix(&authoritative, "/rpc/range/")
            .expect("project exact barrier snapshot");
        assert_eq!(range.authority, authority);
        assert_eq!(range.value.len(), 1);
        let range_response = cluster_kv_authoritative_range_prefix_response_rpc_payload(&range)
            .expect("range response");
        assert_eq!(
            decode_cluster_kv_authoritative_range_prefix_rpc_body(&range_response.body)
                .expect("decode range response"),
            range
        );

        let watch_request = cluster_kv_authoritative_watch_start_rpc_payload("/rpc/range/")
            .expect("authoritative watch request");
        assert_eq!(
            watch_request.route,
            CLUSTER_KV_AUTHORITATIVE_WATCH_START_ROUTE
        );
        assert_eq!(
            decode_cluster_kv_authoritative_watch_start_rpc_request_body(&watch_request.body)
                .expect("decode watch request"),
            ClusterKvAuthoritativeWatchStartRequest {
                prefix: "/rpc/range/".to_string(),
            }
        );
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(9),
            prefix: "/rpc/range/".to_string(),
            next_revision: authority.revision.next(),
        };
        let watch = KvAuthoritativeRead {
            value: registration,
            authority,
        };
        let watch_response = cluster_kv_authoritative_watch_start_response_rpc_payload(&watch)
            .expect("watch response");
        assert_eq!(
            decode_cluster_kv_authoritative_watch_start_rpc_body(&watch_response.body)
                .expect("decode watch response"),
            watch
        );

        let invalid_watch = KvAuthoritativeRead {
            value: ClusterKvWatchRegistration {
                next_revision: authority.revision,
                ..watch.value.clone()
            },
            authority,
        };
        assert!(matches!(
            cluster_kv_authoritative_watch_start_response_rpc_payload(&invalid_watch),
            Err(KvError::AuthorityUnavailable { .. })
        ));

        let drain = ClusterKvWatchDrainRequest {
            watch_id: watch.value.watch_id,
            wait_timeout_millis: 10,
        };
        let drain_payload =
            cluster_kv_local_watch_drain_rpc_payload(&drain).expect("watch drain payload");
        assert_eq!(drain_payload.route, CLUSTER_KV_LOCAL_WATCH_DRAIN_ROUTE);
        assert_eq!(
            decode_cluster_kv_rpc_body::<ClusterKvWatchDrainRequest>(&drain_payload.body)
                .expect("decode drain request"),
            drain
        );
        let cancel = ClusterKvWatchCancelRequest {
            watch_id: watch.value.watch_id,
        };
        let cancel_payload =
            cluster_kv_local_watch_cancel_rpc_payload(&cancel).expect("watch cancel payload");
        assert_eq!(cancel_payload.route, CLUSTER_KV_LOCAL_WATCH_CANCEL_ROUTE);
        assert_eq!(
            decode_cluster_kv_rpc_body::<ClusterKvWatchCancelRequest>(&cancel_payload.body)
                .expect("decode cancel request"),
            cancel
        );
    }

    #[test]
    fn exact_entry_rpc_contract_does_not_expand_colliding_prefix_history() {
        let key = cluster_kv_raft_config_key();
        let exact = KvEntry {
            key: key.clone(),
            value: b"config".to_vec(),
            create_revision: KvRevision(3),
            modify_revision: KvRevision(5),
            version: KvVersion(2),
            lease_id: None,
        };
        let history = KvEntry {
            key: format!("{key}-changes/change-a"),
            value: b"history".to_vec(),
            create_revision: KvRevision(4),
            modify_revision: KvRevision(4),
            version: KvVersion(1),
            lease_id: None,
        };
        let snapshot = KvSnapshot {
            revision: KvRevision(5),
            compacted_revision: KvRevision::ZERO,
            entries: vec![history, exact.clone()],
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        }
        .canonicalized();
        assert_eq!(
            snapshot.range_prefix(&key).expect("colliding prefix").len(),
            2
        );

        let request = cluster_kv_authoritative_entry_rpc_payload(key.clone())
            .expect("authoritative entry request");
        assert_eq!(request.route, CLUSTER_KV_AUTHORITATIVE_ENTRY_ROUTE);
        assert_eq!(
            decode_cluster_kv_authoritative_entry_rpc_request_body(&request.body)
                .expect("decode authoritative entry request"),
            ClusterKvEntryRequest { key: key.clone() }
        );

        let authority = KvAuthorityProof {
            term: 7,
            commit_index: 11,
            revision: snapshot.revision,
            basis: KvAuthorityBasis::CurrentTermQuorum {
                voter_acks: 2,
                required_quorum: 2,
            },
        };
        let authoritative = KvAuthoritativeRead {
            value: snapshot.get(&key).cloned(),
            authority,
        };
        let response = cluster_kv_authoritative_entry_response_rpc_payload(&authoritative)
            .expect("authoritative entry response");
        let decoded = decode_cluster_kv_authoritative_entry_rpc_body(&response.body)
            .expect("decode authoritative entry response");
        assert_eq!(decoded.value, Some(exact.clone()));
        let invalid = KvAuthoritativeRead {
            value: authoritative.value.clone(),
            authority: KvAuthorityProof {
                basis: KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 1,
                    required_quorum: 2,
                },
                ..authoritative.authority
            },
        };
        let invalid_body =
            encode_cluster_kv_rpc_body(&invalid).expect("encode invalid authoritative entry");
        assert!(matches!(
            decode_cluster_kv_authoritative_entry_rpc_body(&invalid_body),
            Err(KvError::AuthorityUnavailable { .. })
        ));

        let local_request =
            cluster_kv_local_entry_rpc_payload(key.clone()).expect("local entry request");
        assert_eq!(local_request.route, CLUSTER_KV_LOCAL_ENTRY_ROUTE);
        assert_eq!(
            decode_cluster_kv_local_entry_rpc_request_body(&local_request.body)
                .expect("decode local entry request"),
            ClusterKvEntryRequest { key }
        );
        let local = KvLocalRead {
            value: Some(exact.clone()),
            revision: snapshot.revision,
            observed_term: 7,
            applied_index: 11,
            known_leader: None,
        };
        let local_response =
            cluster_kv_local_entry_response_rpc_payload(&local).expect("local entry response");
        assert_eq!(
            decode_cluster_kv_local_entry_rpc_body(&local_response.body)
                .expect("decode local entry response")
                .value,
            Some(exact)
        );
    }

    #[test]
    fn authoritative_exact_key_set_preserves_order_cardinality_and_containment() {
        let entry_a = KvEntry {
            key: "/exact/a".to_string(),
            value: b"a".to_vec(),
            create_revision: KvRevision(1),
            modify_revision: KvRevision(3),
            version: KvVersion(2),
            lease_id: None,
        };
        let entry_b = KvEntry {
            key: "/exact/b".to_string(),
            value: b"b".to_vec(),
            create_revision: KvRevision(2),
            modify_revision: KvRevision(4),
            version: KvVersion(2),
            lease_id: None,
        };
        let snapshot = KvSnapshot {
            revision: KvRevision(4),
            compacted_revision: KvRevision::ZERO,
            entries: vec![entry_b.clone(), entry_a.clone()],
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        }
        .canonicalized();
        let keys = vec![
            entry_b.key.clone(),
            "/exact/missing".to_string(),
            entry_a.key.clone(),
            entry_b.key.clone(),
        ];
        let request =
            cluster_kv_authoritative_entries_rpc_payload(&keys).expect("exact-key-set request");
        assert_eq!(request.route, CLUSTER_KV_AUTHORITATIVE_ENTRIES_ROUTE);
        assert_eq!(
            decode_cluster_kv_authoritative_entries_rpc_request_body(&request.body)
                .expect("decode exact-key-set request")
                .keys,
            keys
        );

        let snapshot_read = KvAuthoritativeRead {
            value: snapshot,
            authority: KvAuthorityProof {
                term: 3,
                commit_index: 9,
                revision: KvRevision(4),
                basis: KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 2,
                    required_quorum: 2,
                },
            },
        };
        let projected = project_cluster_kv_authoritative_entries(&snapshot_read, &keys)
            .expect("ordered exact-key-set projection");
        assert_eq!(
            projected.value,
            vec![
                Some(entry_b.clone()),
                None,
                Some(entry_a),
                Some(entry_b.clone()),
            ]
        );
        let response = cluster_kv_authoritative_entries_response_rpc_payload(&keys, &projected)
            .expect("exact-key-set response");
        assert_eq!(
            decode_cluster_kv_authoritative_entries_rpc_body(&response.body, &keys)
                .expect("decode exact-key-set response"),
            projected
        );

        let mut wrong_key = projected.clone();
        wrong_key.value[0] = Some(KvEntry {
            key: "/exact/not-b".to_string(),
            ..entry_b.clone()
        });
        assert!(matches!(
            validate_cluster_kv_authoritative_entries_read(&keys, &wrong_key),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        let mut wrong_cardinality = projected.clone();
        wrong_cardinality.value.pop();
        assert!(matches!(
            validate_cluster_kv_authoritative_entries_read(&keys, &wrong_cardinality),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        let mut inconsistent_duplicate = projected;
        inconsistent_duplicate.value[3] = Some(KvEntry {
            value: b"changed".to_vec(),
            ..entry_b
        });
        assert!(matches!(
            validate_cluster_kv_authoritative_entries_read(&keys, &inconsistent_duplicate),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        assert!(cluster_kv_authoritative_entries_rpc_payload(&[]).is_err());
        let oversized = vec![String::new(); CLUSTER_KV_AUTHORITATIVE_ENTRIES_MAX_KEYS + 1];
        assert!(cluster_kv_authoritative_entries_rpc_payload(&oversized).is_err());
    }

    #[test]
    fn request_outcomes_cover_committed_rejected_unknown_conflict_and_expired() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-request-outcomes");
        let paths = ClusterKvPaths::new(&root);
        let empty_snapshot = InProcessKvStore::new().snapshot().expect("empty snapshot");
        let authoritative_snapshot = KvAuthoritativeRead {
            value: empty_snapshot.clone(),
            authority: KvAuthorityProof {
                term: 1,
                commit_index: 1,
                revision: empty_snapshot.revision,
                basis: KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 1,
                    required_quorum: 1,
                },
            },
        };

        let submitted = KvCommandRequest::generated(KvCommand::Barrier);
        mark_cluster_kv_request_submitted(&paths, &submitted).expect("mark submitted");
        assert!(matches!(
            resolve_cluster_kv_request_outcome(&paths, &empty_snapshot, &submitted.request_id,)
                .expect("submitted outcome"),
            KvRequestOutcome::Unknown { .. }
        ));
        mark_cluster_kv_request_unknown(&paths, &submitted, "quorum response was ambiguous")
            .expect("mark unknown");
        assert_eq!(
            resolve_cluster_kv_request_outcome(&paths, &empty_snapshot, &submitted.request_id,)
                .expect("unknown outcome"),
            KvRequestOutcome::Unknown {
                detail: "quorum response was ambiguous".to_string(),
            }
        );
        mark_cluster_kv_request_rejected_before_commit(
            &paths,
            &submitted,
            "a later local retry was rejected",
        )
        .expect("later rejection does not erase uncertainty");
        assert_eq!(
            resolve_cluster_kv_request_outcome(&paths, &empty_snapshot, &submitted.request_id,)
                .expect("uncertainty remains"),
            KvRequestOutcome::Unknown {
                detail: "quorum response was ambiguous".to_string(),
            }
        );

        let rejected = KvCommandRequest::generated(KvCommand::Barrier);
        mark_cluster_kv_request_rejected_before_commit(&paths, &rejected, "not a verified leader")
            .expect("mark rejected");
        let outcome_request =
            cluster_kv_request_outcome_rpc_payload(&ClusterKvRequestOutcomeRequest {
                request_id: rejected.request_id.clone(),
            })
            .expect("outcome request");
        let outcome_response = handle_cluster_kv_request_outcome_rpc_payload(
            &paths,
            &authoritative_snapshot,
            &outcome_request.body,
        )
        .expect("handle outcome route");
        assert_eq!(
            decode_cluster_kv_request_outcome_rpc_body(&outcome_response.body)
                .expect("decode outcome"),
            ClusterKvRequestOutcomeRead {
                authority: authoritative_snapshot.authority,
                outcome: KvRequestOutcome::RejectedBeforeCommit {
                    reason: "not a verified leader".to_string(),
                },
            }
        );
        let unproven = ClusterKvRequestOutcomeRead {
            authority: KvAuthorityProof {
                term: 1,
                commit_index: 1,
                revision: KvRevision::ZERO,
                basis: KvAuthorityBasis::ExactCommittedRequest,
            },
            outcome: KvRequestOutcome::Unknown {
                detail: "not proven".to_string(),
            },
        };
        let unproven_body = encode_cluster_kv_rpc_body(&unproven).expect("unproven outcome body");
        assert!(matches!(
            decode_cluster_kv_request_outcome_rpc_body(&unproven_body),
            Err(KvError::AuthorityUnavailable { .. })
        ));

        let invalid = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/invalid/lease".to_string(),
            value: b"value".to_vec(),
            lease_id: Some(LeaseId(999)),
        }));
        let invalid_node = NodeId::from_legacy_named("node_request_preflight").expect("node");
        assert_eq!(
            paths
                .raft_store()
                .append_request_uncommitted(&invalid_node, invalid.clone())
                .expect_err("invalid request must be rejected before append"),
            KvError::UnknownLease {
                lease_id: LeaseId(999),
            }
        );
        assert!(matches!(
            resolve_cluster_kv_request_outcome(&paths, &empty_snapshot, &invalid.request_id)
                .expect("preflight rejection outcome"),
            KvRequestOutcome::RejectedBeforeCommit { .. }
        ));
        assert_eq!(
            paths
                .raft_store()
                .open_node(&invalid_node)
                .expect("open preflight node")
                .last_log_index(),
            0
        );

        let mut store = InProcessKvStore::new();
        let committed = KvCommandRequest::generated(KvCommand::Barrier);
        let committed_record = KvCommittedRequestRecord {
            request_id: committed.request_id.clone(),
            command_digest: committed.digest().expect("committed digest"),
            term: 2,
            log_index: 3,
            revision: KvRevision::ZERO,
            txn_response: None,
        };
        store
            .record_committed_request(committed_record.clone())
            .expect("record committed request");
        let committed_snapshot = store.snapshot().expect("committed snapshot");
        assert_eq!(
            resolve_cluster_kv_request_outcome(&paths, &committed_snapshot, &committed.request_id,)
                .expect("committed outcome"),
            KvRequestOutcome::Committed(committed_record.clone())
        );
        let committed_request =
            cluster_kv_request_outcome_rpc_payload(&ClusterKvRequestOutcomeRequest {
                request_id: committed.request_id.clone(),
            })
            .expect("committed outcome request");
        let authoritative_committed = KvAuthoritativeRead {
            value: committed_snapshot,
            authority: KvAuthorityProof {
                term: 2,
                commit_index: 3,
                revision: KvRevision::ZERO,
                basis: KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 2,
                    required_quorum: 2,
                },
            },
        };
        let committed_response = handle_cluster_kv_request_outcome_rpc_payload(
            &paths,
            &authoritative_committed,
            &committed_request.body,
        )
        .expect("committed outcome response");
        assert_eq!(
            decode_cluster_kv_request_outcome_rpc_body(&committed_response.body)
                .expect("decode committed outcome"),
            ClusterKvRequestOutcomeRead {
                authority: authoritative_committed.authority,
                outcome: KvRequestOutcome::Committed(committed_record.clone()),
            }
        );
        let conflicting_record = KvCommittedRequestRecord {
            command_digest: kv_command_digest(&KvCommand::Op(KvOp::Delete {
                key: "/different".to_string(),
            }))
            .expect("conflicting digest"),
            ..committed_record
        };
        assert!(matches!(
            store.record_committed_request(conflicting_record),
            Err(KvError::RequestIdConflict { .. })
        ));

        let expired_id = KvRequestId::generate();
        let oversized_record = KvCommittedRequestRecord {
            request_id: expired_id.clone(),
            command_digest: kv_command_digest(&KvCommand::Barrier).expect("digest"),
            term: 3,
            log_index: 4,
            revision: KvRevision::ZERO,
            txn_response: Some(KvTxnResponse {
                succeeded: true,
                revision: KvRevision::ZERO,
                responses: vec![KvOpResponse::Delete {
                    key: "x".repeat(MAX_COMMITTED_KV_REQUEST_BYTES.saturating_add(1)),
                    deleted: false,
                }],
            }),
        };
        store
            .record_committed_request(oversized_record)
            .expect("oversized record is evicted into an expiry tombstone");
        assert!(store.request_id_expired(&expired_id));
        assert_eq!(
            resolve_cluster_kv_request_outcome(
                &paths,
                &store.snapshot().expect("expired snapshot"),
                &expired_id,
            )
            .expect("expired outcome"),
            KvRequestOutcome::Expired
        );

        let oversized_attempt = KvCommandRequest::generated(KvCommand::Barrier);
        mark_cluster_kv_request_unknown(
            &paths,
            &oversized_attempt,
            "x".repeat(MAX_CLUSTER_KV_REQUEST_ATTEMPT_BYTES.saturating_add(1)),
        )
        .expect("oversized attempt is evicted into an expiry tombstone");
        assert_eq!(
            read_cluster_kv_request_attempt(&paths, &oversized_attempt.request_id)
                .expect("read oversized attempt"),
            Some(KvRequestOutcome::Expired)
        );
    }

    #[test]
    fn request_attempt_updates_append_without_rewriting_the_checkpoint() {
        #[derive(Serialize)]
        struct LegacyRequestAttemptLedger {
            attempts: Vec<KvRequestAttemptRecord>,
            expired: Vec<KvRequestId>,
        }

        let root = sinomo_testdir::TestDir::new("sinomo-kv-request-attempt-append");
        let paths = ClusterKvPaths::new(&root);
        let retained_request = KvCommandRequest::generated(KvCommand::Barrier);
        let retained_attempt = KvRequestAttemptRecord {
            request_id: retained_request.request_id.clone(),
            command_digest: retained_request.digest().expect("retained digest"),
            state: KvRequestAttemptState::Submitted,
            updated_at: OffsetDateTime::now_utc(),
        };
        write_object_file(
            &paths.request_attempts,
            &LegacyRequestAttemptLedger {
                attempts: vec![retained_attempt],
                expired: Vec::new(),
            },
        )
        .expect("write legacy request-attempt checkpoint");
        let checkpoint_identity =
            file_identity(&paths.request_attempts).expect("checkpoint identity");

        let updated_request = KvCommandRequest::generated(KvCommand::Barrier);
        mark_cluster_kv_request_submitted(&paths, &updated_request).expect("append submitted");
        let first_log_len = std::fs::metadata(&paths.request_attempts_log)
            .expect("first log metadata")
            .len();
        assert!(first_log_len > 0);
        assert_eq!(
            file_identity(&paths.request_attempts),
            Some(checkpoint_identity),
            "a normal update must not rewrite the checkpoint"
        );

        mark_cluster_kv_request_unknown(&paths, &updated_request, "ambiguous response")
            .expect("append unknown");
        let second_log_len = std::fs::metadata(&paths.request_attempts_log)
            .expect("second log metadata")
            .len();
        assert!(
            second_log_len > first_log_len,
            "each state change should append one bounded record"
        );
        assert_eq!(
            file_identity(&paths.request_attempts),
            Some(checkpoint_identity),
            "repeated updates must leave the checkpoint untouched until compaction"
        );
        assert!(matches!(
            read_cluster_kv_request_attempt(&paths, &retained_request.request_id)
                .expect("read legacy checkpoint attempt"),
            Some(KvRequestOutcome::Unknown { .. })
        ));
        assert_eq!(
            read_cluster_kv_request_attempt(&paths, &updated_request.request_id)
                .expect("read appended attempt"),
            Some(KvRequestOutcome::Unknown {
                detail: "ambiguous response".to_string(),
            })
        );
    }

    #[test]
    fn deadline_bound_request_attempt_read_does_not_inherit_ledger_lock_wait() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-request-attempt-deadline-lock");
        let paths = ClusterKvPaths::new(&root);
        std::fs::create_dir_all(&paths.root).expect("create request-attempt root");
        let held_lock = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&paths.request_attempts_lock)
            .expect("open request-attempt lock");
        fs2::FileExt::lock_exclusive(&held_lock).expect("hold request-attempt lock");

        let request_id = KvRequestId::generate();
        let started = Instant::now();
        let result = read_cluster_kv_request_attempt_before(
            &paths,
            &request_id,
            started + Duration::from_millis(50),
        );
        let elapsed = started.elapsed();
        assert!(matches!(result, Err(KvError::Busy { .. })));
        assert!(
            elapsed < Duration::from_millis(500),
            "deadline-bound lookup waited {elapsed:?} instead of its 50ms budget"
        );

        fs2::FileExt::unlock(&held_lock).expect("release request-attempt lock");
        assert_eq!(
            read_cluster_kv_request_attempt_before(
                &paths,
                &request_id,
                Instant::now() + Duration::from_secs(1),
            )
            .expect("fresh lookup after lock release"),
            None
        );
    }

    #[test]
    fn request_attempt_log_repairs_a_partial_tail_without_losing_safe_records() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-request-attempt-partial-tail");
        let paths = ClusterKvPaths::new(&root);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        mark_cluster_kv_request_unknown(&paths, &request, "durable safe record")
            .expect("append safe request-attempt record");
        assert!(
            !paths.request_attempts.exists(),
            "the append hot path should not create a checkpoint"
        );

        let mut log = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.request_attempts_log)
            .expect("open request-attempt log");
        log.write_all(&9_u32.to_be_bytes())
            .and_then(|()| log.write_all(&[1, 2, 3]))
            .and_then(|()| log.sync_data())
            .expect("append partial tail");
        drop(log);

        assert_eq!(
            read_cluster_kv_request_attempt(&paths, &request.request_id)
                .expect("recover safe request-attempt prefix"),
            Some(KvRequestOutcome::Unknown {
                detail: "durable safe record".to_string(),
            })
        );
        assert!(
            paths.request_attempts.exists(),
            "repair should checkpoint the safe prefix"
        );
        assert_eq!(
            std::fs::metadata(&paths.request_attempts_log)
                .expect("repaired log metadata")
                .len(),
            0,
            "repair should discard only the partial tail after checkpointing"
        );
    }

    #[test]
    fn request_attempt_log_repairs_an_oversized_tail_by_typed_error() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-request-attempt-oversized-tail");
        let paths = ClusterKvPaths::new(&root);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        mark_cluster_kv_request_unknown(&paths, &request, "durable safe record")
            .expect("append safe request-attempt record");

        let oversized_length =
            u32::try_from(crate::request::MAX_CLUSTER_KV_REQUEST_ATTEMPT_LOG_RECORD_BYTES + 1)
                .expect("request-attempt record limit fits u32");
        let mut log = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.request_attempts_log)
            .expect("open request-attempt log");
        log.write_all(&oversized_length.to_be_bytes())
            .and_then(|()| log.write_all(b"ignored"))
            .and_then(|()| log.sync_data())
            .expect("append oversized tail");
        drop(log);

        assert_eq!(
            read_cluster_kv_request_attempt(&paths, &request.request_id)
                .expect("recover safe request-attempt prefix"),
            Some(KvRequestOutcome::Unknown {
                detail: "durable safe record".to_string(),
            })
        );
        assert_eq!(
            std::fs::metadata(&paths.request_attempts_log)
                .expect("repaired log metadata")
                .len(),
            0,
            "typed oversized-tail recovery should checkpoint and clear the log"
        );
    }

    #[test]
    fn request_attempt_checkpoint_sequence_makes_log_truncation_crash_safe() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-request-attempt-stale-log");
        let paths = ClusterKvPaths::new(&root);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        mark_cluster_kv_request_unknown(&paths, &request, "latest outcome")
            .expect("append request-attempt record");
        let stale_log_len = std::fs::metadata(&paths.request_attempts_log)
            .expect("request-attempt log metadata")
            .len();
        assert!(stale_log_len > 0);

        // Model a crash after the atomic checkpoint publish but before log
        // truncation. Recovery must not apply the same historical mutations a
        // second time, especially after old expiry tombstones have aged out.
        crate::request::write_cached_request_attempt_checkpoint_for_test(&paths)
            .expect("publish checkpoint without truncating log");

        assert_eq!(
            read_cluster_kv_request_attempt(&paths, &request.request_id)
                .expect("recover checkpoint with stale log"),
            Some(KvRequestOutcome::Unknown {
                detail: "latest outcome".to_string(),
            })
        );
        assert_eq!(
            std::fs::metadata(&paths.request_attempts_log)
                .expect("repaired stale log metadata")
                .len(),
            0,
            "records covered by the checkpoint sequence should be truncated"
        );
    }

    fn committed_request_record_for_byte_accounting(
        log_index: u64,
        payload_bytes: usize,
    ) -> KvCommittedRequestRecord {
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let command_digest = request.digest().expect("barrier digest");
        KvCommittedRequestRecord {
            request_id: request.request_id,
            command_digest,
            term: 1,
            log_index,
            revision: KvRevision::ZERO,
            txn_response: (payload_bytes != 0).then(|| KvTxnResponse {
                succeeded: true,
                revision: KvRevision::ZERO,
                responses: vec![KvOpResponse::Delete {
                    key: "x".repeat(payload_bytes),
                    deleted: false,
                }],
            }),
        }
    }

    fn measured_committed_request_bytes(snapshot: &KvSnapshot) -> usize {
        snapshot
            .committed_requests
            .iter()
            .map(|record| {
                encode_kv_value(record)
                    .expect("encode committed request")
                    .len()
            })
            .try_fold(0_usize, usize::checked_add)
            .expect("test committed request byte total")
    }

    fn assert_committed_request_byte_cache(store: &InProcessKvStore) -> KvSnapshot {
        let snapshot = store.try_snapshot().expect("snapshot byte-accounted store");
        assert_eq!(
            store.committed_request_encoded_bytes,
            measured_committed_request_bytes(&snapshot),
            "cached committed-request bytes must exactly match the retained records"
        );
        assert_eq!(
            store.committed_request_order,
            snapshot
                .committed_requests
                .iter()
                .map(|record| (record.log_index, record.request_id.clone()))
                .collect(),
            "the age index must exactly cover the retained committed requests"
        );
        snapshot
    }

    #[test]
    fn committed_request_byte_cache_tracks_insert_duplicate_and_overflow() {
        let mut store = InProcessKvStore::new();
        let record = committed_request_record_for_byte_accounting(1, 128);
        let expected_bytes = encode_kv_value(&record)
            .expect("encode inserted record")
            .len();
        store
            .record_committed_request(record.clone())
            .expect("insert committed request");
        assert_eq!(store.committed_request_encoded_bytes, expected_bytes);
        let inserted = assert_committed_request_byte_cache(&store);

        let mut duplicate = record.clone();
        duplicate.term = 99;
        duplicate.log_index = 99;
        duplicate.txn_response = Some(KvTxnResponse {
            succeeded: false,
            revision: KvRevision(99),
            responses: vec![KvOpResponse::Delete {
                key: "duplicate response is ignored".to_string(),
                deleted: true,
            }],
        });
        store
            .record_committed_request(duplicate)
            .expect("same-digest duplicate remains idempotent");
        assert_eq!(
            assert_committed_request_byte_cache(&store),
            inserted,
            "an idempotent duplicate must neither replace nor re-account the original record"
        );

        let conflicting = KvCommittedRequestRecord {
            command_digest: kv_command_digest(&KvCommand::Op(KvOp::Delete {
                key: "/different".to_string(),
            }))
            .expect("conflicting digest"),
            ..record
        };
        assert!(matches!(
            store.record_committed_request(conflicting),
            Err(KvError::RequestIdConflict { .. })
        ));
        assert_eq!(assert_committed_request_byte_cache(&store), inserted);

        let mut overflowed = InProcessKvStore::new();
        overflowed.committed_request_encoded_bytes = usize::MAX;
        let overflow_record = committed_request_record_for_byte_accounting(1, 0);
        let overflow_id = overflow_record.request_id.clone();
        assert_eq!(
            overflowed
                .record_committed_request(overflow_record)
                .expect_err("cached byte addition must detect overflow"),
            KvError::ResourceExhausted {
                operation: "measure committed KV request records".to_string(),
                requested_bytes: usize::MAX,
            }
        );
        assert!(overflowed.committed_request(&overflow_id).is_none());
        assert_eq!(overflowed.committed_request_encoded_bytes, usize::MAX);
    }

    #[test]
    fn committed_request_byte_cache_tracks_count_eviction() {
        let mut store = InProcessKvStore::new();
        let mut request_ids = Vec::new();
        request_ids
            .try_reserve(MAX_COMMITTED_KV_REQUESTS.saturating_add(1))
            .expect("reserve request ids");
        for log_index in 1..=MAX_COMMITTED_KV_REQUESTS.saturating_add(1) {
            let record = committed_request_record_for_byte_accounting(log_index as u64, 0);
            request_ids.push(record.request_id.clone());
            store
                .record_committed_request(record)
                .expect("record count-bounded request");
        }

        let snapshot = assert_committed_request_byte_cache(&store);
        assert_eq!(snapshot.committed_requests.len(), MAX_COMMITTED_KV_REQUESTS);
        assert!(store.request_id_expired(&request_ids[0]));
        assert!(store.committed_request(&request_ids[0]).is_none());
        assert!(
            store
                .committed_request(request_ids.last().expect("last id"))
                .is_some()
        );
        assert!(store.committed_request_encoded_bytes <= MAX_COMMITTED_KV_REQUEST_BYTES);
    }

    #[test]
    fn committed_request_byte_cache_tracks_byte_and_oversized_eviction() {
        let payload_bytes = MAX_COMMITTED_KV_REQUEST_BYTES / 2;
        let first = committed_request_record_for_byte_accounting(1, payload_bytes);
        let second = committed_request_record_for_byte_accounting(2, payload_bytes);
        let first_id = first.request_id.clone();
        let second_id = second.request_id.clone();
        let first_bytes = encode_kv_value(&first).expect("encode first record").len();
        let second_bytes = encode_kv_value(&second)
            .expect("encode second record")
            .len();
        assert!(first_bytes <= MAX_COMMITTED_KV_REQUEST_BYTES);
        assert!(second_bytes <= MAX_COMMITTED_KV_REQUEST_BYTES);
        assert!(
            first_bytes
                .checked_add(second_bytes)
                .expect("two-record byte total")
                > MAX_COMMITTED_KV_REQUEST_BYTES
        );

        let mut store = InProcessKvStore::new();
        store
            .record_committed_request(first)
            .expect("record first byte-bounded request");
        store
            .record_committed_request(second)
            .expect("record second byte-bounded request");
        let snapshot = assert_committed_request_byte_cache(&store);
        assert_eq!(snapshot.committed_requests.len(), 1);
        assert_eq!(store.committed_request_encoded_bytes, second_bytes);
        assert!(store.request_id_expired(&first_id));
        assert!(store.committed_request(&second_id).is_some());

        let oversized = committed_request_record_for_byte_accounting(
            1,
            MAX_COMMITTED_KV_REQUEST_BYTES.saturating_add(1),
        );
        let oversized_id = oversized.request_id.clone();
        assert!(
            encode_kv_value(&oversized)
                .expect("encode oversized record")
                .len()
                > MAX_COMMITTED_KV_REQUEST_BYTES
        );
        let mut oversized_store = InProcessKvStore::new();
        oversized_store
            .record_committed_request(oversized)
            .expect("oversized record is immediately evicted");
        let oversized_snapshot = assert_committed_request_byte_cache(&oversized_store);
        assert!(oversized_snapshot.committed_requests.is_empty());
        assert_eq!(oversized_store.committed_request_encoded_bytes, 0);
        assert!(oversized_store.request_id_expired(&oversized_id));
    }

    #[test]
    fn consuming_snapshot_transfers_owned_payloads_without_cloning() {
        let mut store = InProcessKvStore::new();
        store
            .put("/snapshot/move", vec![7_u8; 4096], None)
            .expect("put snapshot payload");
        let entry_value_ptr = store
            .get("/snapshot/move")
            .expect("stored snapshot entry")
            .value
            .as_ptr();
        let event_value_ptr = match &store.events[0].kind {
            KvEventKind::Put { value } => value.as_ptr(),
            KvEventKind::Delete => panic!("put should record a put event"),
        };

        let mut committed = committed_request_record_for_byte_accounting(1, 4096);
        let committed_payload_ptr = match committed
            .txn_response
            .as_mut()
            .and_then(|response| response.responses.first_mut())
        {
            Some(KvOpResponse::Delete { key, .. }) => key.as_ptr(),
            other => panic!("expected committed delete response, got {other:?}"),
        };
        store
            .record_committed_request(committed)
            .expect("record committed request");

        let snapshot = store
            .try_into_snapshot()
            .expect("move store into owned snapshot");
        assert_eq!(
            snapshot
                .get("/snapshot/move")
                .expect("moved snapshot entry")
                .value
                .as_ptr(),
            entry_value_ptr
        );
        assert_eq!(
            match &snapshot.events[0].kind {
                KvEventKind::Put { value } => value.as_ptr(),
                KvEventKind::Delete => panic!("moved event should remain a put"),
            },
            event_value_ptr
        );
        assert_eq!(
            match snapshot.committed_requests[0]
                .txn_response
                .as_ref()
                .and_then(|response| response.responses.first())
            {
                Some(KvOpResponse::Delete { key, .. }) => key.as_ptr(),
                other => panic!("expected moved committed response, got {other:?}"),
            },
            committed_payload_ptr
        );
    }

    #[test]
    fn committed_request_byte_cache_survives_restore_clone_and_snapshot() {
        let mut store = InProcessKvStore::new();
        for (log_index, payload_bytes) in [(1, 0), (2, 64), (3, 1024)] {
            store
                .record_committed_request(committed_request_record_for_byte_accounting(
                    log_index,
                    payload_bytes,
                ))
                .expect("record restore source request");
        }
        let source_snapshot = assert_committed_request_byte_cache(&store);

        let mut duplicate_snapshot = source_snapshot.clone();
        duplicate_snapshot
            .committed_requests
            .push(source_snapshot.committed_requests[0].clone());
        let restored =
            InProcessKvStore::restore(duplicate_snapshot).expect("restore duplicate snapshot");
        assert_eq!(
            assert_committed_request_byte_cache(&restored),
            source_snapshot,
            "restore must retain the existing last-record-wins canonical snapshot semantics"
        );

        let mut cloned = restored.clone();
        assert_eq!(
            cloned.committed_request_encoded_bytes,
            restored.committed_request_encoded_bytes
        );
        assert_eq!(
            assert_committed_request_byte_cache(&cloned),
            source_snapshot
        );
        cloned
            .record_committed_request(committed_request_record_for_byte_accounting(4, 2048))
            .expect("mutate cloned store");
        let cloned_snapshot = assert_committed_request_byte_cache(&cloned);
        assert_eq!(cloned_snapshot.committed_requests.len(), 4);
        assert_eq!(
            assert_committed_request_byte_cache(&restored),
            source_snapshot,
            "clone mutation must not affect the source records or cached total"
        );
    }

    #[test]
    fn cluster_raft_rpc_payloads_encode_kv_owned_bodies() {
        let node_id = NodeId::from_legacy_named("node_kv_raft_rpc_payloads").expect("node");
        let state = ClusterBootstrapState::initialized_locally(
            sinomo_base::Id::from_legacy_named("cluster_kv_raft_rpc_payloads").expect("cluster"),
            "kv raft rpc payloads",
            node_id.clone(),
            "node",
            "pk",
            OffsetDateTime::now_utc(),
        );
        let append_request = ClusterRaftAppendRequest {
            state: state.clone(),
            append: RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 2,
                leader_id: node_id.clone(),
                prev_log_index: 1,
                prev_log_term: 1,
                entries: Vec::new(),
                leader_commit: 1,
            },
            snapshot: None,
            read_index_probe: false,
            read_index_config_revision: None,
        };
        let append_payload =
            cluster_raft_append_rpc_payload(&append_request).expect("append payload");
        assert_eq!(append_payload.route, CLUSTER_RAFT_APPEND_ROUTE);
        assert_eq!(append_payload.category, CLUSTER_RAFT_RPC_CATEGORY);
        assert_eq!(
            decode_cluster_raft_append_rpc_request_body(&append_payload.body)
                .expect("append request body"),
            append_request
        );
        #[derive(Serialize)]
        struct LegacyClusterRaftAppendRequest {
            state: ClusterBootstrapState,
            append: RaftAppendEntriesRequest,
            snapshot: Option<RaftSnapshot>,
        }
        let legacy_append = encode_cluster_kv_rpc_body(&LegacyClusterRaftAppendRequest {
            state: append_request.state.clone(),
            append: append_request.append.clone(),
            snapshot: append_request.snapshot.clone(),
        })
        .expect("encode legacy append request");
        assert!(
            !decode_cluster_raft_append_rpc_request_body(&legacy_append)
                .expect("new receiver decodes pre-marker append request")
                .read_index_probe,
            "missing marker must retain ordinary AppendEntries semantics"
        );
        let append_response = ClusterRaftAppendResponse {
            accepted: true,
            detail: "accepted".to_string(),
            state: state.clone(),
            append: RaftAppendEntriesResponse {
                term: 2,
                success: true,
                match_index: 1,
            },
            read_index_gap: None,
        };
        let append_response_payload = cluster_raft_append_response_rpc_payload(&append_response)
            .expect("append response payload");
        assert_eq!(
            decode_cluster_raft_append_rpc_response_body(&append_response_payload.body)
                .expect("append response body"),
            append_response
        );
        #[derive(Serialize, Deserialize)]
        struct PreviousMarkedProbe {
            state: ClusterBootstrapState,
            append: RaftAppendEntriesRequest,
            #[serde(default)]
            snapshot: Option<RaftSnapshot>,
            read_index_probe: bool,
        }
        let mut configured = append_request.clone();
        configured.read_index_probe = true;
        configured.read_index_config_revision = Some(KvRevision(7));
        let new_wire = encode_cluster_kv_rpc_body(&configured).unwrap();
        assert_eq!(
            decode_cluster_raft_append_rpc_request_body(&new_wire).unwrap(),
            configured
        );
        let previous: PreviousMarkedProbe = decode_cluster_kv_rpc_body(&new_wire).unwrap();
        assert!(previous.read_index_probe);
        assert_eq!(previous.append, configured.append);
        let old_wire = encode_cluster_kv_rpc_body(&previous).unwrap();
        assert_eq!(
            decode_cluster_raft_append_rpc_request_body(&old_wire)
                .unwrap()
                .read_index_config_revision,
            None
        );
        let mut confirmed = append_response.clone();
        confirmed.read_index_gap = Some(ClusterRaftReadIndexProbeGap::CommitBehind);
        assert_eq!(
            decode_cluster_raft_append_rpc_response_body(
                &cluster_raft_append_response_rpc_payload(&confirmed)
                    .unwrap()
                    .body
            )
            .unwrap(),
            confirmed
        );
        // A typed probe gap round-trips, a receiver that predates the field
        // sends a response a new leader reads as untyped, and a leader that
        // predates it reads a typed rejection as the ordinary rejection.
        for gap in [
            ClusterRaftReadIndexProbeGap::LogGap,
            ClusterRaftReadIndexProbeGap::ResidentCold,
        ] {
            let typed = ClusterRaftAppendResponse {
                accepted: false,
                detail: "Raft ReadIndex probe rejected by resident state".to_string(),
                state: state.clone(),
                append: RaftAppendEntriesResponse {
                    term: 2,
                    success: false,
                    match_index: 1,
                },
                read_index_gap: Some(gap),
            };
            let body = cluster_raft_append_response_rpc_payload(&typed)
                .expect("typed response payload")
                .body;
            assert_eq!(
                decode_cluster_raft_append_rpc_response_body(&body).expect("typed response"),
                typed
            );
            #[derive(Debug, Deserialize)]
            struct PreGapLeaderView {
                accepted: bool,
                append: RaftAppendEntriesResponse,
            }
            let legacy: PreGapLeaderView =
                decode_cluster_kv_rpc_body(&body).expect("pre-gap leader decodes typed rejection");
            assert!(!legacy.accepted);
            assert_eq!(legacy.append, typed.append);
        }
        #[derive(Serialize)]
        struct LegacyClusterRaftAppendResponse {
            accepted: bool,
            detail: String,
            state: ClusterBootstrapState,
            append: RaftAppendEntriesResponse,
        }
        let legacy_response = encode_cluster_kv_rpc_body(&LegacyClusterRaftAppendResponse {
            accepted: false,
            detail: "Raft ReadIndex probe rejected by resident state".to_string(),
            state: state.clone(),
            append: RaftAppendEntriesResponse {
                term: 2,
                success: false,
                match_index: 1,
            },
        })
        .expect("encode pre-gap response");
        assert_eq!(
            decode_cluster_raft_append_rpc_response_body(&legacy_response)
                .expect("new leader decodes pre-gap response")
                .read_index_gap,
            None,
            "a missing gap must keep the untyped rejection"
        );
        // A reason from a newer follower decodes as the catch-all rather than
        // making the whole response undecodable. The future reason is neither
        // a known name nor a known variant position.
        #[derive(Serialize)]
        #[allow(dead_code)]
        enum FutureClusterRaftReadIndexProbeGap {
            LogGap,
            ResidentCold,
            ReservedForAnotherReason,
            FollowerSuspectsTheLeader,
        }
        #[derive(Serialize)]
        struct FutureClusterRaftAppendResponse {
            accepted: bool,
            detail: String,
            state: ClusterBootstrapState,
            append: RaftAppendEntriesResponse,
            read_index_gap: Option<FutureClusterRaftReadIndexProbeGap>,
        }
        let future_response = encode_cluster_kv_rpc_body(&FutureClusterRaftAppendResponse {
            accepted: false,
            detail: "Raft ReadIndex probe rejected by a newer follower".to_string(),
            state: state.clone(),
            append: RaftAppendEntriesResponse {
                term: 2,
                success: false,
                match_index: 1,
            },
            read_index_gap: Some(FutureClusterRaftReadIndexProbeGap::FollowerSuspectsTheLeader),
        })
        .expect("encode future-gap response");
        let decoded = decode_cluster_raft_append_rpc_response_body(&future_response)
            .expect("a future gap reason must not make the response undecodable");
        assert_eq!(
            decoded.read_index_gap,
            Some(ClusterRaftReadIndexProbeGap::Unrecognized)
        );
        assert!(!decoded.accepted);
        assert_eq!(
            decoded.append,
            RaftAppendEntriesResponse {
                term: 2,
                success: false,
                match_index: 1,
            }
        );

        let vote_request = ClusterRaftVoteRequest {
            state: state.clone(),
            vote: RaftRequestVoteRequest {
                writer_protocol: Default::default(),
                term: 3,
                candidate_id: node_id,
                last_log_index: 1,
                last_log_term: 2,
            },
        };
        let vote_payload = cluster_raft_vote_rpc_payload(&vote_request).expect("vote payload");
        assert_eq!(vote_payload.route, CLUSTER_RAFT_VOTE_ROUTE);
        assert_eq!(vote_payload.category, CLUSTER_RAFT_RPC_CATEGORY);
        assert_eq!(
            decode_cluster_raft_vote_rpc_request_body(&vote_payload.body)
                .expect("vote request body"),
            vote_request
        );
        let vote_response = ClusterRaftVoteResponse {
            accepted: true,
            detail: "granted".to_string(),
            state,
            vote: RaftRequestVoteResponse {
                term: 3,
                vote_granted: true,
            },
        };
        let vote_response_payload =
            cluster_raft_vote_response_rpc_payload(&vote_response).expect("vote response payload");
        assert_eq!(
            decode_cluster_raft_vote_rpc_response_body(&vote_response_payload.body)
                .expect("vote response body"),
            vote_response
        );
        assert_eq!(
            CLUSTER_RAFT_RPC_ROUTE_METADATA,
            [
                (CLUSTER_RAFT_APPEND_ROUTE, CLUSTER_RAFT_RPC_CATEGORY),
                (CLUSTER_RAFT_VOTE_ROUTE, CLUSTER_RAFT_RPC_CATEGORY)
            ]
        );
        assert_eq!(
            CLUSTER_RAFT_RPC_ROUTES,
            [CLUSTER_RAFT_APPEND_ROUTE, CLUSTER_RAFT_VOTE_ROUTE]
        );
        assert_eq!(
            CLUSTER_RAFT_RPC_ROUTE_POLICIES,
            [
                ClusterKvRpcRoutePolicy {
                    route: CLUSTER_RAFT_APPEND_ROUTE,
                    category: CLUSTER_RAFT_RPC_CATEGORY,
                    auth: ClusterKvRouteAuth::LocalOrRaftVoter,
                    required_capabilities: &[CLUSTER_RAFT_APPEND_CAPABILITY],
                },
                ClusterKvRpcRoutePolicy {
                    route: CLUSTER_RAFT_VOTE_ROUTE,
                    category: CLUSTER_RAFT_RPC_CATEGORY,
                    auth: ClusterKvRouteAuth::LocalOrRaftVoter,
                    required_capabilities: &[CLUSTER_RAFT_VOTE_CAPABILITY],
                }
            ]
        );
        assert_eq!(
            cluster_kv_rpc_route_policy(CLUSTER_RAFT_APPEND_ROUTE)
                .expect("raft append policy")
                .auth,
            ClusterKvRouteAuth::LocalOrRaftVoter
        );

        let dispatched_append = handle_cluster_raft_rpc_payload::<_, _, KvError, _>(
            append_payload.route,
            &append_payload.body,
            |request| {
                assert_eq!(request, append_request);
                Ok(append_response.clone())
            },
            |_| -> Result<ClusterRaftVoteResponse, KvError> {
                panic!("append route must not call vote handler")
            },
            |error| error,
        )
        .expect("dispatch append")
        .expect("append route");
        assert_eq!(dispatched_append.route, CLUSTER_RAFT_APPEND_ROUTE);
        assert_eq!(
            decode_cluster_raft_append_rpc_response_body(&dispatched_append.body)
                .expect("dispatched append response"),
            append_response
        );

        let dispatched_vote = handle_cluster_raft_rpc_payload::<_, _, KvError, _>(
            vote_payload.route,
            &vote_payload.body,
            |_| -> Result<ClusterRaftAppendResponse, KvError> {
                panic!("vote route must not call append handler")
            },
            |request| {
                assert_eq!(request, vote_request);
                Ok(vote_response.clone())
            },
            |error| error,
        )
        .expect("dispatch vote")
        .expect("vote route");
        assert_eq!(dispatched_vote.route, CLUSTER_RAFT_VOTE_ROUTE);
        assert_eq!(
            decode_cluster_raft_vote_rpc_response_body(&dispatched_vote.body)
                .expect("dispatched vote response"),
            vote_response
        );

        let unknown = handle_cluster_raft_rpc_payload::<_, _, KvError, _>(
            "/cluster/raft/unknown",
            &[],
            |_| -> Result<ClusterRaftAppendResponse, KvError> {
                panic!("unknown route must not call append handler")
            },
            |_| -> Result<ClusterRaftVoteResponse, KvError> {
                panic!("unknown route must not call vote handler")
            },
            |error| error,
        )
        .expect("unknown route");
        assert!(unknown.is_none());
    }

    #[derive(Debug, Default)]
    struct FixedLocalReadWatchHost {
        seen_range_prefix: Option<String>,
        created_watch: Option<ClusterKvWatchPrefixRequest>,
        drained_watch: Option<ClusterKvWatchDrainRequest>,
        cancelled_watch: Option<ClusterKvWatchCancelRequest>,
    }

    impl ClusterKvLocalReadWatchHost for FixedLocalReadWatchHost {
        type Error = KvError;

        fn kv_error(error: KvError) -> Self::Error {
            error
        }

        fn range_prefix(&mut self, prefix: &str) -> Result<KvLocalRead<Vec<KvEntry>>, Self::Error> {
            self.seen_range_prefix = Some(prefix.to_string());
            Ok(KvLocalRead {
                value: vec![KvEntry {
                    key: format!("{prefix}/value"),
                    value: b"value".to_vec(),
                    create_revision: KvRevision(1),
                    modify_revision: KvRevision(1),
                    version: KvVersion(1),
                    lease_id: None,
                }],
                revision: KvRevision(1),
                observed_term: 2,
                applied_index: 3,
                known_leader: None,
            })
        }

        fn create_watch(
            &mut self,
            request: ClusterKvWatchPrefixRequest,
        ) -> Result<ClusterKvWatchRegistration, Self::Error> {
            self.created_watch = Some(request.clone());
            Ok(ClusterKvWatchRegistration {
                watch_id: WatchId(7),
                prefix: request.prefix,
                next_revision: request.start_revision,
            })
        }

        fn drain_watch(
            &mut self,
            request: ClusterKvWatchDrainRequest,
        ) -> Result<ClusterKvWatchDrainResponse, Self::Error> {
            self.drained_watch = Some(request.clone());
            Ok(ClusterKvWatchDrainResponse {
                watch_id: request.watch_id,
                events: Vec::new(),
                next_revision: KvRevision(11),
            })
        }

        fn cancel_watch(
            &mut self,
            request: ClusterKvWatchCancelRequest,
        ) -> Result<ClusterKvWatchCancelResponse, Self::Error> {
            self.cancelled_watch = Some(request.clone());
            Ok(ClusterKvWatchCancelResponse {
                watch_id: request.watch_id,
                cancelled: true,
            })
        }
    }

    #[test]
    fn cluster_kv_local_read_watch_rpc_dispatch_is_storage_owned() {
        let mut host = FixedLocalReadWatchHost::default();

        let range_body =
            encode_cluster_kv_rpc_body(&"/svc".to_string()).expect("range request body");
        let range_payload = handle_cluster_kv_local_read_watch_rpc_payload(
            CLUSTER_KV_LOCAL_RANGE_PREFIX_ROUTE,
            &range_body,
            &mut host,
        )
        .expect("range dispatch")
        .expect("range route");
        assert_eq!(range_payload.route, CLUSTER_KV_LOCAL_RANGE_PREFIX_ROUTE);
        assert_eq!(range_payload.category, CLUSTER_KV_RPC_CATEGORY);
        assert_eq!(host.seen_range_prefix.as_deref(), Some("/svc"));
        assert_eq!(
            decode_cluster_kv_local_range_prefix_rpc_body(&range_payload.body)
                .expect("range response body")
                .value
                .first()
                .map(|entry| entry.key.as_str()),
            Some("/svc/value")
        );

        let watch_request = ClusterKvWatchPrefixRequest {
            prefix: "/svc".to_string(),
            start_revision: KvRevision(3),
        };
        let watch_body = encode_cluster_kv_rpc_body(&watch_request).expect("watch request body");
        let watch_payload = handle_cluster_kv_local_read_watch_rpc_payload(
            CLUSTER_KV_LOCAL_WATCH_PREFIX_ROUTE,
            &watch_body,
            &mut host,
        )
        .expect("watch dispatch")
        .expect("watch route");
        assert_eq!(watch_payload.route, CLUSTER_KV_LOCAL_WATCH_PREFIX_ROUTE);
        assert_eq!(host.created_watch, Some(watch_request));
        assert_eq!(
            decode_cluster_kv_rpc_body::<ClusterKvWatchRegistration>(&watch_payload.body)
                .expect("watch response body")
                .watch_id,
            WatchId(7)
        );

        let drain_request = ClusterKvWatchDrainRequest {
            watch_id: WatchId(7),
            wait_timeout_millis: 5,
        };
        let drain_body = encode_cluster_kv_rpc_body(&drain_request).expect("drain request body");
        let drain_payload = handle_cluster_kv_local_read_watch_rpc_payload(
            CLUSTER_KV_LOCAL_WATCH_DRAIN_ROUTE,
            &drain_body,
            &mut host,
        )
        .expect("drain dispatch")
        .expect("drain route");
        assert_eq!(drain_payload.route, CLUSTER_KV_LOCAL_WATCH_DRAIN_ROUTE);
        assert_eq!(host.drained_watch, Some(drain_request));
        assert_eq!(
            decode_cluster_kv_rpc_body::<ClusterKvWatchDrainResponse>(&drain_payload.body)
                .expect("drain response body")
                .next_revision,
            KvRevision(11)
        );

        let cancel_request = ClusterKvWatchCancelRequest {
            watch_id: WatchId(7),
        };
        let cancel_body = encode_cluster_kv_rpc_body(&cancel_request).expect("cancel request body");
        let cancel_payload = handle_cluster_kv_local_read_watch_rpc_payload(
            CLUSTER_KV_LOCAL_WATCH_CANCEL_ROUTE,
            &cancel_body,
            &mut host,
        )
        .expect("cancel dispatch")
        .expect("cancel route");
        assert_eq!(cancel_payload.route, CLUSTER_KV_LOCAL_WATCH_CANCEL_ROUTE);
        assert_eq!(host.cancelled_watch, Some(cancel_request));
        assert!(
            decode_cluster_kv_rpc_body::<ClusterKvWatchCancelResponse>(&cancel_payload.body)
                .expect("cancel response body")
                .cancelled
        );

        assert!(
            handle_cluster_kv_local_read_watch_rpc_payload(
                CLUSTER_KV_WATCH_EVENTS_ROUTE,
                &[],
                &mut host,
            )
            .expect("watch events stays external")
            .is_none()
        );
    }

    #[test]
    fn cluster_kv_paths_define_cluster_storage_layout() {
        let root = PathBuf::from("/sinomo-cluster");
        let paths = ClusterKvPaths::new(&root);

        assert_eq!(paths.snapshot, root.join("kv-snapshot.sobj"));
        assert_eq!(paths.raft, root.join("kv-raft"));
        assert_eq!(paths.watches, root.join("watches"));
        assert_eq!(paths.watches_lock, root.join("watches.lock"));
        assert_eq!(paths.watches_next_id, root.join("watches-next.sobj"));
        assert_eq!(paths.watch_events, root.join("watch-events.sobj"));
        assert_eq!(paths.watch_events_log, root.join("watch-events.sobjlog"));
        assert_eq!(
            paths.request_attempts,
            root.join("kv-request-attempts.sobj")
        );
        assert_eq!(
            paths.request_attempts_log,
            root.join("kv-request-attempts.sobjlog")
        );
        assert_eq!(
            paths.request_attempts_lock,
            root.join("kv-request-attempts.lock")
        );
        let node_id = NodeId::from_legacy_named("node_path_layout").expect("node");
        assert_eq!(
            paths.raft_wal_paths(&node_id).root,
            root.join("kv-raft").join(node_id.as_str())
        );
        assert_eq!(
            paths.watch_path(WatchId(7)),
            root.join("watches/watch-7.sobj")
        );
    }

    #[test]
    fn cluster_kv_paths_prefix_read_uses_materialized_snapshot_limits() {
        let root = temp_raft_root("sinomo-kv-cluster-prefix-read");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let cache = paths.local_cache();
        let mut store = InProcessKvStore::new();
        for (key, value) in [
            ("/apps/a", b"one".to_vec()),
            ("/apps/b", b"two".to_vec()),
            ("/other/c", b"three".to_vec()),
        ] {
            store.put(key, value, None).expect("put");
        }
        cache
            .write_snapshot(&store.snapshot().expect("snapshot"))
            .expect("write materialized snapshot");

        let entries = read_cluster_kv_prefix_entries(&paths, "/apps/").expect("read prefix");
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.key.as_str())
                .collect::<Vec<_>>(),
            vec!["/apps/a", "/apps/b"]
        );

        let keys = vec![
            "/apps/b".to_string(),
            "/missing".to_string(),
            "/apps/a".to_string(),
        ];
        let coherent = read_cluster_kv_cached_entries_consistently(&paths, &keys)
            .expect("read coherent exact entries");
        assert_eq!(coherent.len(), keys.len());
        assert_eq!(
            coherent
                .iter()
                .map(|entry| entry.as_ref().map(|entry| entry.key.as_str()))
                .collect::<Vec<_>>(),
            vec![Some("/apps/b"), None, Some("/apps/a")]
        );

        let error = read_cluster_kv_prefix_entries_limited(&paths, "/apps/", 1)
            .expect_err("prefix entry limit");
        assert_eq!(
            error,
            KvError::RangeLimit {
                prefix: "/apps/".to_string(),
                max_entries: 1,
            }
        );
    }

    #[test]
    fn cluster_kv_paths_read_missing_materialized_snapshot_as_empty() {
        let root = temp_raft_root("sinomo-kv-cluster-missing-snapshot-read");
        let paths = ClusterKvPaths::new(root.to_path_buf());

        assert_eq!(
            read_cluster_kv_entry(&paths, "/missing").expect("read missing entry"),
            None
        );
        assert_eq!(
            read_cluster_kv_prefix_entries(&paths, "/missing/").expect("read missing prefix"),
            Vec::new()
        );
        let keys = vec!["/missing-a".to_string(), "/missing-b".to_string()];
        assert_eq!(
            read_cluster_kv_cached_entries_consistently(&paths, &keys)
                .expect("read coherent missing entries"),
            vec![None, None]
        );
    }

    #[test]
    fn cluster_kv_watch_drain_events_filter_sort_and_dedupe() {
        let duplicate = test_kv_put_event(5, "/svc/b", b"b");
        let persisted_events = vec![
            test_kv_put_event(3, "/svc/c", b"c"),
            test_kv_put_event(2, "/svc/old", b"old"),
            test_kv_put_event(4, "/other/a", b"other"),
            duplicate.clone(),
        ];
        let snapshot = test_kv_snapshot_with_events(vec![
            test_kv_put_event(4, "/svc/a", b"a"),
            duplicate,
            test_kv_delete_event(6, "/svc/d"),
        ]);
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(9),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(3),
        };

        let events = collect_cluster_kv_watch_drain_events(
            &persisted_events,
            &snapshot,
            &registration,
            usize::MAX,
        )
        .expect("collect watch drain events");

        assert_eq!(
            events
                .iter()
                .map(|event| (event.revision.0, event.key.as_str()))
                .collect::<Vec<_>>(),
            vec![(3, "/svc/c"), (4, "/svc/a"), (5, "/svc/b"), (6, "/svc/d")]
        );
    }

    #[test]
    fn cluster_kv_watch_drain_payload_limit_keeps_revision_groups() {
        let events = vec![
            test_kv_put_event(7, "/svc/a", b"a"),
            test_kv_put_event(7, "/svc/b", b"larger-than-limit"),
            test_kv_put_event(8, "/svc/c", b"c"),
        ];
        let snapshot = test_kv_snapshot_with_events(Vec::new());
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(10),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(7),
        };
        let max_payload_bytes = cluster_kv_watch_event_payload_bytes(&events[0]);

        let drained = collect_cluster_kv_watch_drain_events(
            &events,
            &snapshot,
            &registration,
            max_payload_bytes,
        )
        .expect("collect watch drain events");

        assert_eq!(
            drained
                .iter()
                .map(|event| (event.revision.0, event.key.as_str()))
                .collect::<Vec<_>>(),
            vec![(7, "/svc/a"), (7, "/svc/b")]
        );
    }

    #[test]
    fn cluster_kv_watch_registration_cursor_persist_policy_uses_storage_thresholds() {
        assert!(!cluster_kv_watch_registration_cursor_should_persist(
            1,
            KvRevision(2),
            KvRevision(1),
            true,
            Some(Duration::from_secs(1)),
        ));
        assert!(cluster_kv_watch_registration_cursor_should_persist(
            CLUSTER_KV_WATCH_DEFERRED_CURSOR_MAX_EVENTS,
            KvRevision(2),
            KvRevision(1),
            true,
            Some(Duration::from_secs(1)),
        ));
        assert!(cluster_kv_watch_registration_cursor_should_persist(
            1,
            KvRevision(CLUSTER_KV_WATCH_DEFERRED_CURSOR_MAX_REVISION_LAG + 1),
            KvRevision(1),
            true,
            Some(Duration::from_secs(1)),
        ));
        assert!(cluster_kv_watch_registration_cursor_should_persist(
            1,
            KvRevision(2),
            KvRevision(1),
            false,
            Some(Duration::from_secs(1)),
        ));
        assert!(cluster_kv_watch_registration_cursor_should_persist(
            1,
            KvRevision(2),
            KvRevision(1),
            true,
            None,
        ));
        assert!(cluster_kv_watch_registration_cursor_should_persist(
            1,
            KvRevision(2),
            KvRevision(1),
            true,
            Some(CLUSTER_KV_WATCH_DEFERRED_CURSOR_MAX_AGE),
        ));
    }

    #[test]
    fn cluster_kv_materialized_snapshot_deferral_is_key_predicate_driven() {
        let events = vec![
            test_kv_put_event(1, "/deferred/a", b"a"),
            test_kv_delete_event(2, "/deferred/b"),
        ];

        assert!(cluster_kv_events_can_defer_materialized_snapshot(
            &events,
            |key| key.starts_with("/deferred/"),
        ));

        let mixed_events = vec![
            test_kv_put_event(1, "/deferred/a", b"a"),
            test_kv_put_event(2, "/durable/a", b"a"),
        ];
        assert!(!cluster_kv_events_can_defer_materialized_snapshot(
            &mixed_events,
            |key| key.starts_with("/deferred/"),
        ));
        assert!(!cluster_kv_events_can_defer_materialized_snapshot(
            &[],
            |key| key.starts_with("/deferred/"),
        ));
    }

    #[test]
    fn cluster_kv_materialized_snapshot_default_defer_policy_covers_high_churn_status_keys() {
        assert!(!cluster_kv_key_can_defer_materialized_snapshot(
            "/cluster/network/connectivity/node-a/node-b"
        ));
        assert!(cluster_kv_key_can_defer_materialized_snapshot(
            "/cluster/network/info/node-a"
        ));
        assert!(cluster_kv_key_can_defer_materialized_snapshot(
            "/cluster/node-status/node-a"
        ));
        assert_eq!(
            cluster_kv_keyspace_class("/cluster/endpoints/node-a/endpoint-a"),
            ClusterKvKeyspaceClass::Operational
        );
        assert_eq!(
            cluster_kv_default_read_authority_for_key("/cluster/policy/capabilities/node-a"),
            KvReadAuthority::Local
        );
        assert!(cluster_kv_key_can_defer_materialized_snapshot(
            "/cluster/endpoints/node-a/endpoint-a"
        ));
        assert_eq!(
            cluster_kv_keyspace_class("/cluster/services/dfs/node-a"),
            ClusterKvKeyspaceClass::Critical,
            "service reconciliation still has cross-process snapshot readers"
        );
        assert!(!cluster_kv_key_can_defer_materialized_snapshot(
            "/cluster/services/dfs/node-a"
        ));
        assert_eq!(
            cluster_kv_keyspace_class("/dfs/filesystems/fs-a/metadata-authority-barriers/services"),
            ClusterKvKeyspaceClass::Operational
        );
        assert!(cluster_kv_key_can_defer_materialized_snapshot(
            "/dfs/filesystems/fs-a/metadata-authority-barriers/root"
        ));
        for critical_key in [
            "/dfs/filesystems/fs-a/metadata-shards/root",
            "/dfs/filesystems/fs-a/metadata-operation-floors/root",
            "/dfs/filesystems/fs-a/metadata-membership-handoffs/root",
            "/dfs/filesystems/fs-a/metadata-head-watermarks/root",
            "/dfs/filesystems/fs-a/metadata-authority-barriers",
            "/dfs/filesystems/fs-a/metadata-authority-barriers/",
            "/dfs/filesystems/fs-a/metadata-authority-barriers/root/extra",
            "/dfs/filesystems//metadata-authority-barriers/root",
        ] {
            assert_eq!(
                cluster_kv_keyspace_class(critical_key),
                ClusterKvKeyspaceClass::Critical,
                "DFS control key {critical_key} must fail closed"
            );
        }
        assert_eq!(
            cluster_kv_keyspace_class("/cluster/members/node-a"),
            ClusterKvKeyspaceClass::Critical
        );
        assert_eq!(
            cluster_kv_default_read_authority_for_key("/cluster/rollout/desired"),
            KvReadAuthority::Authoritative
        );
        assert!(!cluster_kv_key_can_defer_materialized_snapshot(
            "/cluster/members/node-a"
        ));
        assert!(!cluster_kv_key_can_defer_materialized_snapshot(
            "/config/models/default"
        ));
        assert_eq!(
            cluster_kv_keyspace_class("/future/unclassified/key"),
            ClusterKvKeyspaceClass::Critical,
            "unknown prefixes fail closed"
        );
    }

    #[test]
    fn cluster_kv_snapshot_delta_defers_only_predicate_matched_changes() {
        let entry = |key: &str, value: &[u8]| KvEntry {
            key: key.to_string(),
            value: value.to_vec(),
            create_revision: KvRevision(1),
            modify_revision: KvRevision(1),
            version: KvVersion(1),
            lease_id: None,
        };
        let snapshot = |revision: u64, entries: Vec<KvEntry>| KvSnapshot {
            revision: KvRevision(revision),
            compacted_revision: KvRevision::ZERO,
            entries,
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };
        let key_can_defer = |key: &str| key.starts_with("/deferred/");

        let existing = snapshot(
            1,
            vec![entry("/deferred/a", b"old"), entry("/durable/a", b"same")],
        );
        let deferable_change = snapshot(
            2,
            vec![entry("/deferred/a", b"new"), entry("/durable/a", b"same")],
        );
        let durable_change = snapshot(
            3,
            vec![entry("/deferred/a", b"old"), entry("/durable/a", b"new")],
        );

        assert!(cluster_kv_snapshot_delta_only_deferable(
            &existing,
            &deferable_change,
            key_can_defer,
        ));
        assert!(!cluster_kv_snapshot_delta_only_deferable(
            &existing,
            &durable_change,
            key_can_defer,
        ));
        assert!(!cluster_kv_snapshot_delta_only_deferable(
            &existing,
            &existing,
            key_can_defer,
        ));
    }

    #[test]
    fn imported_cluster_kv_snapshot_defers_only_predicate_matched_materialized_delta() {
        let root = temp_raft_root("sinomo-kv-imported-snapshot-deferral");
        let paths = ClusterKvPaths::new(&root);
        let key_can_defer = |key: &str| key.starts_with("/deferred/");

        let mut store = InProcessKvStore::new();
        store
            .put("/durable/a", b"same".to_vec(), None)
            .expect("write durable seed");
        store
            .put("/deferred/a", b"old".to_vec(), None)
            .expect("write deferred seed");
        write_cluster_kv_snapshot(&paths, &store.snapshot().expect("snapshot"))
            .expect("write initial snapshot");

        let mut imported_store =
            InProcessKvStore::restore(store.snapshot().expect("snapshot")).expect("restore");
        imported_store
            .put("/deferred/a", b"new".to_vec(), None)
            .expect("write deferred import");
        let wrote = write_imported_cluster_kv_snapshot_if_changed(
            &paths,
            &imported_store.snapshot().expect("snapshot"),
            key_can_defer,
        )
        .expect("write imported deferred snapshot");
        assert!(!wrote);
        let cached = read_cluster_kv_cached_snapshot(&paths).expect("read cached snapshot");
        assert_eq!(
            cached
                .get("/deferred/a")
                .expect("deferred entry")
                .value
                .as_slice(),
            b"old"
        );

        let mut equal_revision_conflict = cached.clone();
        equal_revision_conflict
            .entries
            .iter_mut()
            .find(|entry| entry.key == "/deferred/a")
            .expect("deferred conflict entry")
            .value = b"conflict".to_vec();
        assert_eq!(equal_revision_conflict.revision, cached.revision);
        assert!(cluster_kv_snapshot_delta_only_deferable(
            &cached,
            &equal_revision_conflict,
            key_can_defer,
        ));
        assert_eq!(
            write_imported_cluster_kv_snapshot_if_changed(
                &paths,
                &equal_revision_conflict,
                key_can_defer,
            )
            .expect_err("equal-revision divergence must not defer"),
            KvError::ImportedSnapshotRevisionConflict {
                revision: cached.revision,
            }
        );
        assert_eq!(
            read_cluster_kv_cached_snapshot(&paths).expect("read cache after rejected conflict"),
            cached,
            "a deferable-key predicate must not hide an equal-revision conflict"
        );

        let mut durable_store = InProcessKvStore::restore(cached).expect("restore");
        durable_store
            .put("/durable/a", b"new".to_vec(), None)
            .expect("write durable import");
        let wrote = write_imported_cluster_kv_snapshot_if_changed(
            &paths,
            &durable_store.snapshot().expect("snapshot"),
            key_can_defer,
        )
        .expect("write imported durable snapshot");
        assert!(wrote);
        let cached = read_cluster_kv_cached_snapshot(&paths).expect("read updated snapshot");
        assert_eq!(
            cached
                .get("/durable/a")
                .expect("durable entry")
                .value
                .as_slice(),
            b"new"
        );
    }

    #[test]
    fn cluster_kv_raft_publish_helpers_materialize_snapshot_in_kv() {
        let root = temp_raft_root("sinomo-kv-raft-publish-commit");
        let paths = ClusterKvPaths::new(&root);
        let store = paths.raft_store();
        let mut kv = InProcessKvStore::new();
        kv.put("/kv/a", b"a".to_vec(), None)
            .expect("write commit entry");
        let snapshot = kv.snapshot().expect("snapshot");
        let result = ClusterKvRaftCommitResult {
            observation_receipt: None,
            snapshot: (snapshot.clone()).into(),
            txn_response: None,
            events: (snapshot.events.clone()).into(),
            committed_request: KvCommittedRequestRecord {
                request_id: KvRequestId::generate(),
                command_digest: kv_command_digest(&KvCommand::Barrier).expect("digest"),
                term: 1,
                log_index: 1,
                revision: snapshot.revision,
                txn_response: None,
            },
        };

        let wrote = store
            .publish_commit_result(&result, |_| false)
            .expect("publish commit result");
        assert!(wrote);
        let wrote = store
            .publish_commit_result(&result, |_| false)
            .expect("publish unchanged commit result");
        assert!(!wrote);
        let cached = read_cluster_kv_cached_snapshot(&paths).expect("read published snapshot");
        assert_eq!(
            cached
                .get("/kv/a")
                .expect("published entry")
                .value
                .as_slice(),
            b"a"
        );

        let restored_root = temp_raft_root("sinomo-kv-raft-publish-restored");
        let restored_paths = ClusterKvPaths::new(&restored_root);
        let restored_store = restored_paths.raft_store();
        std::fs::create_dir_all(&restored_paths.root).expect("restored root");
        std::fs::write(&restored_paths.snapshot, b"corrupt materialized snapshot")
            .expect("corrupt materialized snapshot");
        let generation_before = cluster_kv_watch_generation(&restored_paths);
        let outcome = RaftAppendEntriesApplyOutcome {
            response: RaftAppendEntriesResponse {
                term: 1,
                success: true,
                match_index: 1,
            },
            snapshot: snapshot.clone().into(),
            snapshot_restored: true,
            restored_snapshot: Some(snapshot.clone().into()),
            committed_events: Vec::new().into(),

            observation_receipt: None,
            restored_snapshot_applied_index: None,
        };
        let wrote = restored_store
            .publish_append_entries_apply_outcome(&outcome, |_| true)
            .expect("publish restored append outcome");
        assert!(wrote);
        assert_eq!(
            cluster_kv_watch_generation(&restored_paths),
            generation_before.saturating_add(1),
            "authoritative snapshot restoration must notify local watch readers"
        );
        let cached =
            read_cluster_kv_cached_snapshot(&restored_paths).expect("read restored snapshot");
        assert_eq!(
            cached
                .get("/kv/a")
                .expect("restored entry")
                .value
                .as_slice(),
            b"a"
        );

        let mut divergent_materialization = snapshot.clone();
        divergent_materialization.revision = KvRevision(snapshot.revision.0.saturating_add(7));
        divergent_materialization.events.clear();
        let divergent_entry = divergent_materialization
            .entries
            .first_mut()
            .expect("divergent entry");
        divergent_entry.modify_revision = divergent_materialization.revision;
        divergent_entry.version = KvVersion(divergent_entry.version.0.saturating_add(1));
        assert!(kv_snapshot_durable_eq(
            &divergent_materialization,
            &snapshot
        ));
        assert_ne!(divergent_materialization, snapshot);
        assert!(
            write_cluster_kv_materialized_snapshot_if_changed(
                &restored_paths,
                &divergent_materialization,
            )
            .expect("seed divergent materialized bookkeeping")
        );
        let generation_before_exact_restore = cluster_kv_watch_generation(&restored_paths);
        let wrote = restored_store
            .publish_append_entries_apply_outcome(&outcome, |_| true)
            .expect("replace divergent materialization from anchored snapshot");
        assert!(
            wrote,
            "anchored restoration must replace durable-equivalent but non-identical bookkeeping"
        );
        assert_eq!(
            cluster_kv_watch_generation(&restored_paths),
            generation_before_exact_restore.saturating_add(1),
            "exact authoritative replacement must wake local watch readers"
        );
        assert_eq!(
            read_cluster_kv_cached_snapshot(&restored_paths)
                .expect("read exact authoritative materialization"),
            snapshot,
            "anchored restoration must publish the exact authoritative snapshot"
        );
    }

    #[test]
    fn cluster_kv_materialized_snapshot_freshness_uses_storage_thresholds() {
        assert!(cluster_kv_materialized_snapshot_is_fresh_enough_against(
            KvRevision(10),
            KvRevision(11),
            Some(Duration::from_secs(1)),
        ));
        assert!(!cluster_kv_materialized_snapshot_is_fresh_enough_against(
            KvRevision(12),
            KvRevision(11),
            Some(Duration::from_secs(1)),
        ));
        assert!(!cluster_kv_materialized_snapshot_is_fresh_enough_against(
            KvRevision(1),
            KvRevision(1 + CLUSTER_KV_DEFERRED_MATERIALIZED_MAX_REVISION_LAG),
            Some(Duration::from_secs(1)),
        ));
        assert!(!cluster_kv_materialized_snapshot_is_fresh_enough_against(
            KvRevision(10),
            KvRevision(11),
            None,
        ));
        assert!(!cluster_kv_materialized_snapshot_is_fresh_enough_against(
            KvRevision(10),
            KvRevision(11),
            Some(CLUSTER_KV_DEFERRED_MATERIALIZED_MIN_INTERVAL),
        ));
    }

    #[test]
    fn cluster_kv_event_containment_and_snapshot_compare_are_storage_semantics() {
        let retained = vec![
            test_kv_put_event(1, "/kv/a", b"a"),
            test_kv_delete_event(2, "/kv/b"),
        ];
        assert!(cluster_kv_events_contain_all(
            &retained,
            &[test_kv_put_event(1, "/kv/a", b"a")],
        ));
        assert!(!cluster_kv_events_contain_all(
            &retained,
            &[test_kv_put_event(1, "/kv/a", b"changed")],
        ));

        let cluster_id = Id::from_legacy_named("cluster_kv_watch_fanout_needed").expect("cluster");
        let leader_id =
            NodeId::from_legacy_named("node_kv_watch_fanout_needed_leader").expect("leader");
        let state = ClusterBootstrapState::initialized_locally(
            cluster_id,
            "kv watch fanout needed",
            leader_id.clone(),
            "leader",
            "pk-leader",
            OffsetDateTime::now_utc(),
        );
        let first = test_kv_put_event(1, "/kv/watch/fanout/first", b"first");
        let second = test_kv_put_event(2, "/kv/watch/fanout/second", b"second");
        let append = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: 1,
            leader_id,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: Vec::new(),
            leader_commit: 1,
        };
        let mut request = ClusterRaftAppendRequest {
            state,
            append,
            snapshot: None,
            read_index_probe: false,
            read_index_config_revision: None,
        };
        assert!(!cluster_raft_append_request_needs_watch_event_fanout(
            &request,
            std::slice::from_ref(&first),
        ));
        let mut fanout_snapshot = InProcessKvStore::new().snapshot().expect("snapshot");
        fanout_snapshot.events = vec![first.clone()];
        request.snapshot = Some(RaftSnapshot {
            last_included_index: 1,
            last_included_term: 1,
            kv: (fanout_snapshot).into(),
        });
        assert!(!cluster_raft_append_request_needs_watch_event_fanout(
            &request,
            std::slice::from_ref(&first),
        ));
        assert!(cluster_raft_append_request_needs_watch_event_fanout(
            &request,
            &[first, second],
        ));

        let snapshot = KvSnapshot {
            revision: KvRevision(3),
            compacted_revision: KvRevision::ZERO,
            entries: vec![KvEntry {
                key: "/kv/a".to_string(),
                value: b"a".to_vec(),
                create_revision: KvRevision(1),
                modify_revision: KvRevision(3),
                version: KvVersion(2),
                lease_id: Some(LeaseId(7)),
            }],
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };
        assert!(cluster_kv_snapshot_compare(
            &snapshot,
            &KvCompare::Exists {
                key: "/kv/a".to_string(),
            },
        ));
        assert!(cluster_kv_snapshot_compare(
            &snapshot,
            &KvCompare::ValueEquals {
                key: "/kv/a".to_string(),
                value: b"a".to_vec(),
            },
        ));
        assert!(cluster_kv_snapshot_compare(
            &snapshot,
            &KvCompare::LeaseEquals {
                key: "/kv/a".to_string(),
                lease_id: Some(LeaseId(7)),
            },
        ));
        assert!(!cluster_kv_snapshot_compare(
            &snapshot,
            &KvCompare::ModifyRevisionEquals {
                key: "/kv/a".to_string(),
                revision: KvRevision(2),
            },
        ));
    }

    #[test]
    fn cluster_kv_watch_event_payload_bytes_count_keys_and_put_values() {
        let put = test_kv_put_event(1, "/svc/value", b"payload");
        let delete = test_kv_delete_event(2, "/svc/deleted");

        assert_eq!(
            cluster_kv_watch_event_payload_bytes(&put),
            "/svc/value".len() + "payload".len()
        );
        assert_eq!(
            cluster_kv_watch_event_payload_bytes(&delete),
            "/svc/deleted".len()
        );
        assert_eq!(
            cluster_kv_watch_events_payload_bytes(&[put, delete]),
            "/svc/value".len() + "payload".len() + "/svc/deleted".len()
        );
    }

    #[test]
    fn cluster_kv_watch_event_fanout_batch_validation_enforces_storage_limits() {
        let events = vec![
            test_kv_put_event(1, "/svc/a", b"a"),
            test_kv_put_event(2, "/svc/b", b"larger"),
            test_kv_delete_event(3, "/svc/c"),
        ];

        assert_eq!(
            validate_cluster_kv_watch_event_fanout_batch_with_limits(&events, 2, usize::MAX),
            Err(ClusterKvWatchEventFanoutBatchLimit::EventCount {
                observed_events: 3,
                max_events: 2,
            })
        );

        let payload_bytes = cluster_kv_watch_events_payload_bytes(&events);
        assert_eq!(
            validate_cluster_kv_watch_event_fanout_batch_with_limits(
                &events,
                events.len(),
                payload_bytes - 1,
            ),
            Err(ClusterKvWatchEventFanoutBatchLimit::PayloadBytes {
                observed_bytes: payload_bytes,
                max_bytes: payload_bytes - 1,
            })
        );

        assert!(
            validate_cluster_kv_watch_event_fanout_batch_with_limits(
                &events,
                events.len(),
                payload_bytes,
            )
            .is_ok()
        );
    }

    #[test]
    fn cluster_kv_watch_event_fanout_batches_are_storage_limited() {
        let events = (0..5)
            .map(|index| test_kv_put_event(index + 1, &format!("/svc/{index}"), b"payload"))
            .collect::<Vec<_>>();

        let count_limited =
            cluster_kv_watch_event_fanout_batches_with_limits(&events, 2, usize::MAX);
        assert_eq!(
            count_limited
                .iter()
                .map(|batch| batch.len())
                .collect::<Vec<_>>(),
            vec![2, 2, 1]
        );

        let payload_limited =
            cluster_kv_watch_event_fanout_batches_with_limits(&events, events.len(), 20);
        assert_eq!(
            payload_limited
                .iter()
                .map(|batch| batch.len())
                .collect::<Vec<_>>(),
            vec![1, 1, 1, 1, 1]
        );
        assert_eq!(
            payload_limited
                .iter()
                .flat_map(|batch| batch.iter().map(|event| event.revision))
                .collect::<Vec<_>>(),
            events
                .iter()
                .map(|event| event.revision)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn cluster_kv_watch_event_compaction_sorts_dedupes_and_bounds_retained_events() {
        let duplicate = test_kv_put_event(3, "/svc/b", b"b");
        let compacted = compact_cluster_kv_watch_events(vec![
            duplicate.clone(),
            test_kv_put_event(1, "/svc/a", b"a"),
            duplicate,
            test_kv_delete_event(2, "/svc/deleted"),
        ]);

        assert_eq!(
            compacted
                .iter()
                .map(|event| (event.revision.0, event.key.as_str()))
                .collect::<Vec<_>>(),
            vec![(1, "/svc/a"), (2, "/svc/deleted"), (3, "/svc/b")]
        );

        let bounded = (0..(MAX_CLUSTER_KV_WATCH_EVENTS + 4))
            .map(|index| test_kv_put_event(index as u64 + 1, &format!("/svc/{index}"), b"value"))
            .collect::<Vec<_>>();
        let compacted = compact_cluster_kv_watch_events(bounded);
        assert_eq!(compacted.len(), MAX_CLUSTER_KV_WATCH_EVENTS);
        assert_eq!(
            compacted.first().expect("first retained").revision,
            KvRevision(5)
        );
    }

    #[test]
    fn cluster_kv_watch_event_compaction_keeps_cutoff_revision_group() {
        let mut events = vec![test_kv_put_event(1, "/svc/old", b"old")];
        for index in 0..5 {
            events.push(test_kv_put_event(
                2,
                &format!("/svc/group/{index}"),
                b"group",
            ));
        }
        for index in 0..(MAX_CLUSTER_KV_WATCH_EVENTS - 2) {
            events.push(test_kv_put_event(
                index as u64 + 3,
                &format!("/svc/new/{index}"),
                b"new",
            ));
        }

        let compacted = compact_cluster_kv_watch_events(events);
        assert_eq!(compacted.len(), MAX_CLUSTER_KV_WATCH_EVENTS + 3);
        assert_eq!(
            compacted.first().expect("first retained").revision,
            KvRevision(2)
        );
        assert!(
            compacted
                .iter()
                .take(5)
                .all(|event| event.revision == KvRevision(2))
        );
    }

    #[test]
    fn cluster_kv_watch_event_incremental_compaction_skips_duplicates() {
        let first = test_kv_put_event(1, "/svc/a", b"a");
        let second = test_kv_put_event(2, "/svc/b", b"b");

        let retained = compact_cluster_kv_watch_events_incremental(
            vec![first.clone()],
            &[first.clone(), second.clone()],
        );

        assert_eq!(retained, vec![first.clone(), second.clone()]);
        assert!(cluster_kv_events_contain(&retained, &first));
        assert!(cluster_kv_events_contain(&retained, &second));
    }

    #[test]
    fn cluster_kv_watch_event_append_checkpoint_policy_uses_storage_limits() {
        assert!(!cluster_kv_watch_event_append_should_checkpoint(
            1, 1, 0, 0, 1
        ));
        assert!(cluster_kv_watch_event_append_should_checkpoint(
            MAX_CLUSTER_KV_WATCH_EVENTS + 1,
            1,
            0,
            0,
            1,
        ));
        assert!(cluster_kv_watch_event_append_should_checkpoint(
            1,
            1,
            MAX_CLUSTER_KV_WATCH_EVENT_LOG_RECORDS - 1,
            0,
            1,
        ));
        assert!(cluster_kv_watch_event_append_should_checkpoint(
            1,
            1,
            0,
            MAX_CLUSTER_KV_WATCH_EVENT_LOG_BYTES - 1,
            1,
        ));
        assert!(cluster_kv_watch_event_append_should_checkpoint(
            1,
            1,
            usize::MAX,
            u64::MAX,
            u64::MAX,
        ));
    }

    #[test]
    fn cluster_kv_watch_event_log_open_for_append_creates_and_reopens_log() {
        let root = temp_raft_root("sinomo-kv-watch-event-log-open");
        let paths = ClusterKvPaths::new(root.to_path_buf());

        let first = open_cluster_kv_watch_event_log_for_append(&paths).expect("open new log");
        lock_cluster_kv_watch_event_log_for_append(&paths, &first).expect("lock new log");
        assert!(paths.watch_events_log.exists());
        first.unlock().expect("unlock new log");
        drop(first);

        let mut second =
            open_cluster_kv_watch_event_log_for_append(&paths).expect("reopen existing log");
        lock_cluster_kv_watch_event_log_for_append(&paths, &second).expect("lock reopened log");
        let batch =
            encode_cluster_kv_watch_event_log_batch(&[test_kv_put_event(1, "/svc/a", b"a")])
                .expect("encode log");
        append_cluster_kv_watch_event_log_batch_to_file(&paths, &mut second, &batch)
            .expect("append reopened log");
        second.unlock().expect("unlock reopened log");
        drop(second);

        let read = read_cluster_kv_watch_event_log(&paths).expect("read log");
        assert_eq!(read.records, 1);
    }

    #[test]
    fn cluster_kv_watch_event_log_batch_encodes_records_and_bytes() {
        let events = vec![
            test_kv_put_event(1, "/svc/a", b"a"),
            test_kv_delete_event(2, "/svc/b"),
        ];

        let batch = encode_cluster_kv_watch_event_log_batch(&events).expect("encode batch");

        assert_eq!(batch.records.len(), events.len());
        assert_eq!(
            batch.bytes,
            batch
                .records
                .iter()
                .map(|record| 4_u64 + record.len() as u64)
                .sum::<u64>()
        );
        let decoded = batch
            .records
            .iter()
            .map(|record| decode_cluster_kv_watch_event_log_record(record))
            .collect::<Result<Vec<_>, _>>()
            .expect("decode records");
        assert_eq!(decoded, events);
    }

    #[test]
    fn cluster_kv_watch_event_log_batch_appends_to_log_file() {
        let root = temp_raft_root("sinomo-kv-watch-event-log-append");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let parent = paths.watch_events_log.parent().expect("log parent");
        std::fs::create_dir_all(parent).expect("create log parent");
        let mut log_file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&paths.watch_events_log)
            .expect("open log");
        let events = vec![
            test_kv_put_event(1, "/svc/a", b"a"),
            test_kv_delete_event(2, "/svc/b"),
        ];
        let batch = encode_cluster_kv_watch_event_log_batch(&events).expect("encode log");

        assert_eq!(
            append_cluster_kv_watch_event_log_batch_to_file(&paths, &mut log_file, &batch)
                .expect("append log"),
            batch.bytes
        );
        drop(log_file);

        let read = read_cluster_kv_watch_event_log(&paths).expect("read log");
        assert_eq!(read.events, events);
        assert_eq!(read.records, 2);
    }

    #[test]
    fn cluster_kv_watch_event_log_marks_oversized_tail_truncated_by_typed_error() {
        let root = temp_raft_root("sinomo-kv-watch-event-log-oversized-tail");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let parent = paths.watch_events_log.parent().expect("log parent");
        std::fs::create_dir_all(parent).expect("create log parent");
        let event = test_kv_put_event(1, "/svc/a", b"a");
        let mut log_file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&paths.watch_events_log)
            .expect("open log");
        let batch =
            encode_cluster_kv_watch_event_log_batch(std::slice::from_ref(&event)).expect("encode");
        append_cluster_kv_watch_event_log_batch_to_file(&paths, &mut log_file, &batch)
            .expect("append valid event");
        let oversized_length = u32::try_from(MAX_CLUSTER_KV_WATCH_EVENT_RECORD_BYTES + 1)
            .expect("watch-event record limit fits u32");
        log_file
            .write_all(&oversized_length.to_be_bytes())
            .and_then(|()| log_file.write_all(b"ignored"))
            .and_then(|()| log_file.sync_data())
            .expect("append oversized tail");
        drop(log_file);

        let read = read_cluster_kv_watch_event_log(&paths).expect("read safe event prefix");
        assert_eq!(read.events, vec![event]);
        assert_eq!(read.records, 1);
        assert!(read.truncated);
    }

    #[test]
    fn cluster_kv_watch_event_log_truncates_log_file() {
        let root = temp_raft_root("sinomo-kv-watch-event-log-truncate");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let parent = paths.watch_events_log.parent().expect("log parent");
        std::fs::create_dir_all(parent).expect("create log parent");
        let mut log_file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&paths.watch_events_log)
            .expect("open log");
        let batch = encode_cluster_kv_watch_event_log_batch(&[
            test_kv_put_event(1, "/svc/a", b"a"),
            test_kv_delete_event(2, "/svc/b"),
        ])
        .expect("encode log");
        append_cluster_kv_watch_event_log_batch_to_file(&paths, &mut log_file, &batch)
            .expect("append log");

        truncate_cluster_kv_watch_event_log_file(&paths, &mut log_file).expect("truncate log");
        drop(log_file);

        let read = read_cluster_kv_watch_event_log(&paths).expect("read log");
        assert!(read.events.is_empty());
        assert_eq!(read.records, 0);
        assert_eq!(
            std::fs::metadata(&paths.watch_events_log)
                .expect("log metadata")
                .len(),
            0
        );
    }

    #[test]
    fn cluster_kv_watch_events_read_merges_checkpoint_and_log() {
        let root = temp_raft_root("sinomo-kv-watch-events-read");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let checkpoint = vec![
            test_kv_put_event(1, "/svc/a", b"a"),
            test_kv_put_event(2, "/svc/b", b"b"),
        ];
        write_cluster_kv_watch_event_checkpoint(&paths, &checkpoint).expect("checkpoint");

        let log_events = vec![
            test_kv_put_event(3, "/svc/c", b"c"),
            test_kv_put_event(4, "/svc/d", b"d"),
        ];
        let batch = encode_cluster_kv_watch_event_log_batch(&log_events).expect("encode log");
        let parent = paths.watch_events_log.parent().expect("log parent");
        std::fs::create_dir_all(parent).expect("create log parent");
        let mut log_file = std::fs::File::create(&paths.watch_events_log).expect("create log");
        for record in &batch.records {
            let len = u32::try_from(record.len()).expect("record length");
            log_file
                .write_all(&len.to_be_bytes())
                .and_then(|()| log_file.write_all(record))
                .expect("write log record");
        }
        log_file.sync_data().expect("sync log");

        let mut observed_read_bytes = 0_u64;
        let read = read_cluster_kv_watch_events_with_observer(&paths, |bytes| {
            observed_read_bytes = observed_read_bytes.saturating_add(bytes);
        })
        .expect("read watch events");

        assert_eq!(read.log_records, log_events.len());
        assert!(read.append_safe);
        assert_eq!(
            read.events
                .iter()
                .map(|event| event.revision)
                .collect::<Vec<_>>(),
            vec![KvRevision(1), KvRevision(2), KvRevision(3), KvRevision(4)]
        );
        assert_eq!(observed_read_bytes, batch.bytes);
    }

    #[test]
    fn cluster_kv_watch_events_append_to_storage_uses_cache_view() {
        let root = temp_raft_root("sinomo-kv-watch-events-append-storage");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let first = test_kv_put_event(1, "/svc/a", b"a");
        let second = test_kv_put_event(2, "/svc/b", b"b");
        let mut observed_read_bytes = 0_u64;
        let mut observed_write_bytes = 0_u64;

        let first_report = append_cluster_kv_watch_events_to_storage_with_observers(
            &paths,
            &[first.clone(), second.clone()],
            None,
            |bytes| observed_read_bytes = observed_read_bytes.saturating_add(bytes),
            |bytes| observed_write_bytes = observed_write_bytes.saturating_add(bytes),
        )
        .expect("append first batch");

        assert_eq!(first_report.appended, vec![first.clone(), second.clone()]);
        assert_eq!(first_report.retained, vec![first.clone(), second.clone()]);
        assert_eq!(first_report.log_records, 2);
        assert!(first_report.append_safe);
        assert_eq!(observed_read_bytes, 0);
        assert!(observed_write_bytes > 0);

        let log_bytes = std::fs::metadata(&paths.watch_events_log)
            .expect("log metadata")
            .len();
        let cache = ClusterKvWatchEventAppendCacheView {
            events: first_report.retained.clone(),
            log_records: first_report.log_records,
            log_bytes,
            append_safe: first_report.append_safe,
        };
        observed_read_bytes = 0;
        observed_write_bytes = 0;
        let duplicate_report = append_cluster_kv_watch_events_to_storage_with_observers(
            &paths,
            std::slice::from_ref(&first),
            Some(&cache),
            |bytes| observed_read_bytes = observed_read_bytes.saturating_add(bytes),
            |bytes| observed_write_bytes = observed_write_bytes.saturating_add(bytes),
        )
        .expect("append duplicate");

        assert!(duplicate_report.appended.is_empty());
        assert_eq!(duplicate_report.retained, cache.events);
        assert_eq!(duplicate_report.log_records, cache.log_records);
        assert_eq!(observed_read_bytes, 0);
        assert_eq!(observed_write_bytes, 0);

        let third = test_kv_put_event(3, "/svc/c", b"c");
        observed_read_bytes = 0;
        observed_write_bytes = 0;
        let second_cache = ClusterKvWatchEventAppendCacheView {
            events: duplicate_report.retained.clone(),
            log_records: duplicate_report.log_records,
            log_bytes,
            append_safe: duplicate_report.append_safe,
        };
        let second_report = append_cluster_kv_watch_events_to_storage_with_observers(
            &paths,
            std::slice::from_ref(&third),
            Some(&second_cache),
            |bytes| observed_read_bytes = observed_read_bytes.saturating_add(bytes),
            |bytes| observed_write_bytes = observed_write_bytes.saturating_add(bytes),
        )
        .expect("append second batch");

        assert_eq!(second_report.appended, vec![third.clone()]);
        assert_eq!(
            second_report.retained,
            vec![first.clone(), second.clone(), third.clone()]
        );
        assert_eq!(second_report.log_records, 3);
        assert_eq!(observed_read_bytes, 0);
        assert!(observed_write_bytes > 0);
        assert_eq!(
            read_cluster_kv_watch_events(&paths)
                .expect("read retained events")
                .events,
            second_report.retained
        );
    }

    #[test]
    fn cluster_kv_watch_registration_file_validates_watch_id_and_removes() {
        let root = temp_raft_root("sinomo-kv-watch-registration-file");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let path = paths.watch_path(WatchId(7));
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(7),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(3),
        };

        write_cluster_kv_watch_registration_file(&path, &registration).expect("write registration");
        assert_eq!(
            read_cluster_kv_watch_registration_file(&path, WatchId(7)).expect("read registration"),
            registration
        );
        assert!(
            !write_cluster_kv_watch_registration_file_create_new(&path, &registration)
                .expect("create existing registration"),
            "create-new registration writes must not clobber existing watch files"
        );
        assert_eq!(
            read_cluster_kv_watch_registration_file(&path, WatchId(8)),
            Err(KvError::UnknownWatch {
                watch_id: WatchId(8),
            })
        );
        assert!(
            remove_cluster_kv_watch_registration_file_if_exists(&path)
                .expect("remove registration")
        );
        assert!(
            !remove_cluster_kv_watch_registration_file_if_exists(&path)
                .expect("remove absent registration")
        );
    }

    #[test]
    fn cluster_kv_watch_allocator_state_defaults_and_normalizes_next_id() {
        let root = temp_raft_root("sinomo-kv-watch-allocator-state");
        let paths = ClusterKvPaths::new(root.to_path_buf());

        assert_eq!(
            read_cluster_kv_watch_allocator_state(&paths).expect("default allocator"),
            ClusterKvWatchAllocatorState::initial_for_missing_state(1)
        );

        let persisted = ClusterKvWatchAllocatorState {
            next_watch_id: 0,
            active_watch_count: Some(3),
            pruned_compacted_revision: Some(KvRevision(11)),
        };
        write_cluster_kv_watch_allocator_state(&paths, &persisted).expect("write allocator");
        assert_eq!(
            read_cluster_kv_watch_allocator_state(&paths).expect("read allocator"),
            ClusterKvWatchAllocatorState {
                next_watch_id: 1,
                active_watch_count: Some(3),
                pruned_compacted_revision: Some(KvRevision(11)),
            }
        );
    }

    #[test]
    fn cluster_kv_watch_allocator_lock_creates_durable_lock_file() {
        let root = temp_raft_root("sinomo-kv-watch-allocator-lock");
        let paths = ClusterKvPaths::new(root.to_path_buf());

        let lock = lock_cluster_kv_watch_allocator(&paths).expect("lock allocator");

        assert!(paths.watches_lock.exists());
        lock.unlock().expect("unlock allocator");
    }

    #[test]
    fn cluster_kv_watch_allocator_scan_policy_uses_trust_count_and_compaction() {
        let allocator = ClusterKvWatchAllocatorState {
            next_watch_id: 5,
            active_watch_count: Some(2),
            pruned_compacted_revision: Some(KvRevision(7)),
        };

        assert!(cluster_kv_watch_allocator_needs_scan(
            false,
            &allocator,
            KvRevision(7)
        ));
        assert!(!cluster_kv_watch_allocator_needs_scan(
            true,
            &allocator,
            KvRevision(7)
        ));
        assert!(cluster_kv_watch_allocator_needs_scan(
            true,
            &allocator,
            KvRevision(8)
        ));
        assert!(cluster_kv_watch_allocator_needs_scan(
            true,
            &ClusterKvWatchAllocatorState {
                active_watch_count: None,
                ..allocator.clone()
            },
            KvRevision(7)
        ));
        assert!(cluster_kv_watch_allocator_needs_scan(
            true,
            &ClusterKvWatchAllocatorState {
                pruned_compacted_revision: None,
                ..allocator
            },
            KvRevision(7)
        ));
    }

    #[test]
    fn cluster_kv_watch_allocator_after_scan_repairs_next_id_and_counts() {
        let allocator = ClusterKvWatchAllocatorState {
            next_watch_id: 2,
            active_watch_count: None,
            pruned_compacted_revision: None,
        };
        let scan = ClusterKvWatchScanResult {
            scanned: true,
            removed: 1,
            retained: 3,
            max_seen_id: 9,
            removed_paths: Vec::new(),
            retained_registrations: Vec::new(),
        };

        assert_eq!(
            cluster_kv_watch_allocator_after_scan(allocator, &scan, KvRevision(4)),
            ClusterKvWatchAllocatorState {
                next_watch_id: 10,
                active_watch_count: Some(3),
                pruned_compacted_revision: Some(KvRevision(4)),
            }
        );
    }

    #[test]
    fn cluster_kv_watch_allocator_after_registration_removed_updates_known_count() {
        assert_eq!(
            cluster_kv_watch_allocator_after_registration_removed(ClusterKvWatchAllocatorState {
                next_watch_id: 7,
                active_watch_count: Some(3),
                pruned_compacted_revision: Some(KvRevision(4)),
            }),
            ClusterKvWatchAllocatorState {
                next_watch_id: 7,
                active_watch_count: Some(2),
                pruned_compacted_revision: Some(KvRevision(4)),
            }
        );
        assert_eq!(
            cluster_kv_watch_allocator_after_registration_removed(ClusterKvWatchAllocatorState {
                next_watch_id: 7,
                active_watch_count: Some(0),
                pruned_compacted_revision: Some(KvRevision(4)),
            })
            .active_watch_count,
            Some(0)
        );
        assert_eq!(
            cluster_kv_watch_allocator_after_registration_removed(ClusterKvWatchAllocatorState {
                next_watch_id: 7,
                active_watch_count: None,
                pruned_compacted_revision: Some(KvRevision(4)),
            })
            .active_watch_count,
            None
        );
    }

    #[test]
    fn cluster_kv_watch_registration_create_allocates_and_reports_allocator() {
        let root = temp_raft_root("sinomo-kv-watch-create");
        let paths = ClusterKvPaths::new(root.to_path_buf());

        let first = create_cluster_kv_watch_registration(
            &paths,
            ClusterKvWatchPrefixRequest {
                prefix: "/svc/first/".to_string(),
                start_revision: KvRevision(1),
            },
            KvRevision::ZERO,
            false,
            MAX_CLUSTER_KV_ACTIVE_WATCHES,
        )
        .expect("create first registration");

        assert_eq!(first.registration.watch_id, WatchId(1));
        assert!(first.watch_path.exists());
        assert_eq!(
            first.allocator,
            ClusterKvWatchAllocatorState {
                next_watch_id: 2,
                active_watch_count: Some(1),
                pruned_compacted_revision: Some(KvRevision::ZERO),
            }
        );
        assert!(
            first.scan.as_ref().is_some_and(|scan| scan.scanned),
            "untrusted allocator should force a watch directory scan"
        );
        write_cluster_kv_watch_allocator_state(&paths, &first.allocator)
            .expect("persist allocator");

        let second = create_cluster_kv_watch_registration(
            &paths,
            ClusterKvWatchPrefixRequest {
                prefix: "/svc/second/".to_string(),
                start_revision: KvRevision(1),
            },
            KvRevision::ZERO,
            true,
            MAX_CLUSTER_KV_ACTIVE_WATCHES,
        )
        .expect("create second registration");

        assert_eq!(second.registration.watch_id, WatchId(2));
        assert!(second.scan.is_none());
        assert_eq!(second.allocator.active_watch_count, Some(2));
    }

    #[test]
    fn cluster_kv_watch_lifecycle_helpers_create_drain_append_and_cancel() {
        let root = temp_raft_root("sinomo-kv-watch-lifecycle-helper");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let node_id = NodeId::from_legacy_named("node_kv_watch_lifecycle").expect("node");
        let mut store = InProcessKvStore::new();
        store
            .put("/watch/lifecycle/a", b"a".to_vec(), None)
            .expect("seed snapshot event");
        write_cluster_kv_snapshot(&paths, &store.snapshot().expect("snapshot"))
            .expect("write snapshot");

        let watch = create_cluster_kv_watch_for_node(
            &paths,
            node_id.clone(),
            ClusterKvWatchPrefixRequest {
                prefix: "/watch/lifecycle/".to_string(),
                start_revision: KvRevision(1),
            },
        )
        .expect("create watch");
        assert_eq!(watch.watch_id, WatchId(1));
        assert_eq!(
            read_cluster_kv_watch_allocator_state(&paths)
                .expect("allocator after create")
                .active_watch_count,
            Some(1)
        );

        let drained = drain_cluster_kv_watch_for_node(
            &paths,
            node_id.clone(),
            ClusterKvWatchDrainRequest {
                watch_id: watch.watch_id,
                wait_timeout_millis: 0,
            },
        )
        .expect("drain snapshot event");
        assert_eq!(
            drained
                .events
                .iter()
                .map(|event| event.key.as_str())
                .collect::<Vec<_>>(),
            vec!["/watch/lifecycle/a"]
        );
        assert_eq!(drained.next_revision, KvRevision(2));

        let fanout = KvEvent {
            revision: KvRevision(2),
            key: "/watch/lifecycle/b".to_string(),
            kind: KvEventKind::Put {
                value: b"b".to_vec(),
            },
        };
        assert_eq!(
            append_cluster_kv_watch_events_for_active_watches_for_node(
                &paths,
                node_id.clone(),
                std::slice::from_ref(&fanout),
            )
            .expect("append fanout event"),
            1
        );
        let drained = drain_cluster_kv_watch_for_node(
            &paths,
            node_id,
            ClusterKvWatchDrainRequest {
                watch_id: watch.watch_id,
                wait_timeout_millis: 0,
            },
        )
        .expect("drain fanout event");
        assert_eq!(drained.events, vec![fanout]);
        assert_eq!(drained.next_revision, KvRevision(3));

        let cancelled = cancel_cluster_kv_watch(
            &paths,
            ClusterKvWatchCancelRequest {
                watch_id: watch.watch_id,
            },
        )
        .expect("cancel watch");
        assert!(cancelled.cancelled);
        assert_eq!(
            read_cluster_kv_watch_allocator_state(&paths)
                .expect("allocator after cancel")
                .active_watch_count,
            Some(0)
        );
        assert!(
            !cancel_cluster_kv_watch(
                &paths,
                ClusterKvWatchCancelRequest {
                    watch_id: watch.watch_id,
                },
            )
            .expect("cancel already removed watch")
            .cancelled
        );
    }

    #[test]
    fn cluster_kv_watch_event_handler_skips_storage_without_active_watchers() {
        let root = temp_raft_root("sinomo-kv-watch-fanout-no-active-watchers");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        write_cluster_kv_snapshot(
            &paths,
            &InProcessKvStore::new().snapshot().expect("snapshot"),
        )
        .expect("write empty snapshot");
        let cluster_id =
            Id::from_legacy_named("cluster_kv_watch_fanout_no_active").expect("cluster");
        let leader_id =
            NodeId::from_legacy_named("node_kv_watch_fanout_no_active_leader").expect("leader");
        let mut state = ClusterBootstrapState::initialized_locally(
            cluster_id,
            "kv watch fanout no active",
            leader_id.clone(),
            "leader",
            "pk-leader",
            OffsetDateTime::now_utc(),
        );
        let capabilities = sinomo_node::main_daemon_capabilities(&ClusterMemberRole::Voter);
        state.members[0].capabilities = capabilities.clone();
        state.members[0].allowed_capabilities = capabilities;

        let response = handle_cluster_kv_watch_events(
            &paths,
            &state,
            ClusterKvWatchEventsRequest {
                state: state.clone(),
                leader_id,
                events: vec![test_kv_put_event(1, "/watch/fanout/no-active", b"value")],
            },
        )
        .expect("watch event fanout response");

        assert!(response.accepted);
        assert_eq!(response.stored_events, 0);
        assert!(
            !paths.watch_events.exists(),
            "no active watcher should avoid checkpoint writes"
        );
        assert!(
            !paths.watch_events_log.exists(),
            "no active watcher should avoid log appends"
        );
    }

    #[test]
    fn cluster_kv_watch_event_handler_rejects_invalid_source_before_storage() {
        let root = temp_raft_root("sinomo-kv-watch-fanout-reject-invalid-source");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let cluster_id = Id::from_legacy_named("cluster_kv_watch_fanout_reject").expect("cluster");
        let leader_id =
            NodeId::from_legacy_named("node_kv_watch_fanout_reject_leader").expect("leader");
        let mut state = ClusterBootstrapState::initialized_locally(
            cluster_id,
            "kv watch fanout reject",
            leader_id.clone(),
            "leader",
            "pk-leader",
            OffsetDateTime::now_utc(),
        );
        let capabilities = sinomo_node::main_daemon_capabilities(&ClusterMemberRole::Voter);
        state.members[0].capabilities = capabilities.clone();
        state.members[0].allowed_capabilities = capabilities;

        let peer_cluster = Id::from_legacy_named("cluster_kv_watch_fanout_other").expect("cluster");
        let mut peer_state = state.clone();
        peer_state.cluster_id = peer_cluster;
        let wrong_cluster = handle_cluster_kv_watch_events(
            &paths,
            &state,
            ClusterKvWatchEventsRequest {
                state: peer_state,
                leader_id: leader_id.clone(),
                events: vec![test_kv_put_event(
                    1,
                    "/watch/fanout/wrong-cluster",
                    b"value",
                )],
            },
        )
        .expect("wrong cluster response");
        assert!(!wrong_cluster.accepted);
        assert_eq!(wrong_cluster.stored_events, 0);
        assert!(
            wrong_cluster
                .detail
                .contains("does not match local cluster"),
            "unexpected detail: {}",
            wrong_cluster.detail
        );

        let unauthorized = handle_cluster_kv_watch_events(
            &paths,
            &state,
            ClusterKvWatchEventsRequest {
                state: state.clone(),
                leader_id: NodeId::from_legacy_named("node_kv_watch_fanout_intruder")
                    .expect("node"),
                events: vec![test_kv_put_event(2, "/watch/fanout/intruder", b"value")],
            },
        )
        .expect("unauthorized leader response");
        assert!(!unauthorized.accepted);
        assert_eq!(unauthorized.stored_events, 0);
        assert!(
            unauthorized.detail.contains("unauthorized leader"),
            "unexpected detail: {}",
            unauthorized.detail
        );
        assert!(!paths.watch_events.exists());
        assert!(!paths.watch_events_log.exists());
    }

    #[test]
    fn cluster_kv_watch_registration_create_prunes_and_keeps_high_watermark() {
        let root = temp_raft_root("sinomo-kv-watch-create-scan");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        std::fs::create_dir_all(&paths.watches).expect("watch dir");
        let stale_path = paths.watch_path(WatchId(7));
        let live_path = paths.watch_path(WatchId(9));
        write_cluster_kv_watch_registration_file(
            &stale_path,
            &ClusterKvWatchRegistration {
                watch_id: WatchId(7),
                prefix: "/svc/stale/".to_string(),
                next_revision: KvRevision(1),
            },
        )
        .expect("write stale");
        write_cluster_kv_watch_registration_file(
            &live_path,
            &ClusterKvWatchRegistration {
                watch_id: WatchId(9),
                prefix: "/svc/live/".to_string(),
                next_revision: KvRevision(2),
            },
        )
        .expect("write live");

        let report = create_cluster_kv_watch_registration(
            &paths,
            ClusterKvWatchPrefixRequest {
                prefix: "/svc/new/".to_string(),
                start_revision: KvRevision(2),
            },
            KvRevision(1),
            false,
            MAX_CLUSTER_KV_ACTIVE_WATCHES,
        )
        .expect("create after pruning");

        assert!(!stale_path.exists());
        assert!(live_path.exists());
        assert_eq!(report.registration.watch_id, WatchId(10));
        assert_eq!(report.allocator.active_watch_count, Some(2));
        let scan = report.scan.expect("scan report");
        assert_eq!(scan.retained, 1);
        assert_eq!(scan.removed, 1);
        assert_eq!(scan.max_seen_id, 9);
    }

    #[test]
    fn cluster_kv_watch_registration_drain_advances_cursor_with_cache_action() {
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(3),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(1),
        };
        let snapshot = InProcessKvStore::new().snapshot().expect("snapshot");
        let events = vec![
            KvEvent {
                revision: KvRevision(1),
                key: "/svc/one".to_string(),
                kind: KvEventKind::Put {
                    value: b"one".to_vec(),
                },
            },
            KvEvent {
                revision: KvRevision(2),
                key: "/svc/two".to_string(),
                kind: KvEventKind::Put {
                    value: b"two".to_vec(),
                },
            },
            KvEvent {
                revision: KvRevision(2),
                key: "/other/two".to_string(),
                kind: KvEventKind::Put {
                    value: b"ignored".to_vec(),
                },
            },
        ];

        let report = drain_cluster_kv_watch_registration(
            registration,
            KvRevision(1),
            &events,
            &snapshot,
            MAX_CLUSTER_KV_WATCH_DRAIN_PAYLOAD_BYTES,
            true,
            Some(Duration::ZERO),
        )
        .expect("drain registration");

        assert_eq!(report.response.watch_id, WatchId(3));
        assert_eq!(report.response.next_revision, KvRevision(3));
        assert_eq!(
            report
                .response
                .events
                .iter()
                .map(|event| event.key.as_str())
                .collect::<Vec<_>>(),
            vec!["/svc/one", "/svc/two"]
        );
        assert_eq!(report.registration.next_revision, KvRevision(3));
        assert_eq!(
            report.cursor_action,
            ClusterKvWatchDrainCursorAction::CacheOnly {
                durable_next_revision: KvRevision(1),
            }
        );
    }

    #[test]
    fn cluster_kv_watch_registration_drain_reports_persist_and_compaction() {
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(5),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(1),
        };
        let mut store = InProcessKvStore::new();
        store
            .put("/svc/one", b"one".to_vec(), None)
            .expect("put snapshot event");
        let snapshot = store.snapshot().expect("snapshot");

        let report = drain_cluster_kv_watch_registration(
            registration.clone(),
            KvRevision(1),
            &[],
            &snapshot,
            MAX_CLUSTER_KV_WATCH_DRAIN_PAYLOAD_BYTES,
            false,
            Some(Duration::ZERO),
        )
        .expect("drain registration");

        assert_eq!(report.response.next_revision, KvRevision(2));
        assert_eq!(
            report.cursor_action,
            ClusterKvWatchDrainCursorAction::Persist
        );

        store.compact(KvRevision(1)).expect("compact snapshot");
        assert!(matches!(
            drain_cluster_kv_watch_registration(
                registration,
                KvRevision(1),
                &[],
                &store.snapshot().expect("snapshot"),
                MAX_CLUSTER_KV_WATCH_DRAIN_PAYLOAD_BYTES,
                true,
                Some(Duration::ZERO),
            ),
            Err(KvError::Compacted {
                requested: KvRevision(1),
                compacted: KvRevision(1),
            })
        ));
    }

    #[test]
    fn cluster_kv_watch_registration_remove_reports_allocator_update() {
        let root = temp_raft_root("sinomo-kv-watch-remove");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(7),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(3),
        };
        write_cluster_kv_watch_registration_file(
            &paths.watch_path(registration.watch_id),
            &registration,
        )
        .expect("write registration");
        write_cluster_kv_watch_allocator_state(
            &paths,
            &ClusterKvWatchAllocatorState {
                next_watch_id: 8,
                active_watch_count: Some(2),
                pruned_compacted_revision: Some(KvRevision(1)),
            },
        )
        .expect("write allocator");

        let report = remove_cluster_kv_watch_registration_with_allocator(&paths, WatchId(7))
            .expect("remove registration");

        assert!(report.removed);
        assert!(!report.watch_path.exists());
        assert_eq!(
            report.allocator,
            Some(ClusterKvWatchAllocatorState {
                next_watch_id: 8,
                active_watch_count: Some(1),
                pruned_compacted_revision: Some(KvRevision(1)),
            })
        );
        assert!(
            !remove_cluster_kv_watch_registration_with_allocator(&paths, WatchId(7))
                .expect("remove absent registration")
                .removed
        );
    }

    #[test]
    fn cluster_kv_watch_drain_cursor_persistence_writes_only_when_needed() {
        let root = temp_raft_root("sinomo-kv-watch-drain-cursor-persist");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let watch_path = paths.watch_path(WatchId(7));
        let registration = ClusterKvWatchRegistration {
            watch_id: WatchId(7),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(3),
        };
        write_cluster_kv_watch_registration_file(&watch_path, &registration)
            .expect("write initial registration");
        let advanced = ClusterKvWatchRegistration {
            next_revision: KvRevision(9),
            ..registration.clone()
        };
        let persist_report = ClusterKvWatchDrainRegistrationReport {
            registration: advanced.clone(),
            response: ClusterKvWatchDrainResponse {
                watch_id: advanced.watch_id,
                events: Vec::new(),
                next_revision: advanced.next_revision,
            },
            cursor_action: ClusterKvWatchDrainCursorAction::Persist,
        };

        assert_eq!(
            persist_cluster_kv_watch_drain_cursor(&watch_path, &persist_report)
                .expect("persist cursor"),
            ClusterKvWatchDrainCursorPersistence::Persisted {
                registration: advanced.clone()
            }
        );
        assert_eq!(
            read_cluster_kv_watch_registration_file(&watch_path, WatchId(7))
                .expect("read persisted registration"),
            advanced
        );

        let cache_only = ClusterKvWatchRegistration {
            next_revision: KvRevision(11),
            ..registration.clone()
        };
        let cache_report = ClusterKvWatchDrainRegistrationReport {
            registration: cache_only.clone(),
            response: ClusterKvWatchDrainResponse {
                watch_id: cache_only.watch_id,
                events: Vec::new(),
                next_revision: cache_only.next_revision,
            },
            cursor_action: ClusterKvWatchDrainCursorAction::CacheOnly {
                durable_next_revision: advanced.next_revision,
            },
        };
        assert_eq!(
            persist_cluster_kv_watch_drain_cursor(&watch_path, &cache_report)
                .expect("cache-only cursor"),
            ClusterKvWatchDrainCursorPersistence::CacheOnly {
                registration: cache_only,
                durable_next_revision: advanced.next_revision
            }
        );
        assert_eq!(
            read_cluster_kv_watch_registration_file(&watch_path, WatchId(7))
                .expect("read unchanged durable registration"),
            advanced
        );
    }

    #[test]
    fn cluster_kv_watch_scan_prunes_stale_and_invalid_registrations() {
        let root = temp_raft_root("sinomo-kv-watch-scan");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        std::fs::create_dir_all(&paths.watches).expect("watch dir");
        let stale_path = paths.watch_path(WatchId(7));
        let live_path = paths.watch_path(WatchId(9));
        let mismatched_path = paths.watch_path(WatchId(11));
        let corrupt_path = paths.watch_path(WatchId(13));
        write_cluster_kv_watch_registration_file(
            &stale_path,
            &ClusterKvWatchRegistration {
                watch_id: WatchId(7),
                prefix: "/svc/stale/".to_string(),
                next_revision: KvRevision(1),
            },
        )
        .expect("write stale");
        let live = ClusterKvWatchRegistration {
            watch_id: WatchId(9),
            prefix: "/svc/live/".to_string(),
            next_revision: KvRevision(2),
        };
        write_cluster_kv_watch_registration_file(&live_path, &live).expect("write live");
        write_cluster_kv_watch_registration_file(
            &mismatched_path,
            &ClusterKvWatchRegistration {
                watch_id: WatchId(1),
                prefix: "/svc/mismatched/".to_string(),
                next_revision: KvRevision(2),
            },
        )
        .expect("write mismatched");
        std::fs::write(&corrupt_path, b"not-a-sinomo-object").expect("write corrupt");

        let scan =
            scan_cluster_kv_watch_registrations(&paths, KvRevision(1)).expect("scan watches");

        assert!(scan.scanned);
        assert_eq!(scan.retained, 1);
        assert_eq!(scan.removed, 3);
        assert_eq!(scan.max_seen_id, 13);
        assert_eq!(
            scan.retained_registrations,
            vec![ClusterKvWatchScanRegistration {
                path: live_path.clone(),
                registration: live,
            }]
        );
        assert!(!stale_path.exists(), "stale registration should be pruned");
        assert!(live_path.exists(), "live registration should remain");
        assert!(
            !mismatched_path.exists(),
            "mismatched registration should be pruned"
        );
        assert!(
            !corrupt_path.exists(),
            "corrupt registration should be pruned"
        );
        assert!(scan.removed_paths.contains(&stale_path));
        assert!(scan.removed_paths.contains(&mismatched_path));
        assert!(scan.removed_paths.contains(&corrupt_path));
    }

    #[test]
    fn cluster_kv_active_watch_registration_report_updates_allocator_after_scan() {
        let root = temp_raft_root("sinomo-kv-active-watch-report");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        std::fs::create_dir_all(&paths.watches).expect("watch dir");
        let stale = ClusterKvWatchRegistration {
            watch_id: WatchId(2),
            prefix: "/stale/".to_string(),
            next_revision: KvRevision(2),
        };
        write_cluster_kv_watch_registration_file(&paths.watch_path(stale.watch_id), &stale)
            .expect("write stale registration");
        let retained = ClusterKvWatchRegistration {
            watch_id: WatchId(4),
            prefix: "/svc/".to_string(),
            next_revision: KvRevision(9),
        };
        write_cluster_kv_watch_registration_file(&paths.watch_path(retained.watch_id), &retained)
            .expect("write retained registration");
        write_cluster_kv_watch_allocator_state(
            &paths,
            &ClusterKvWatchAllocatorState {
                next_watch_id: 3,
                active_watch_count: Some(99),
                pruned_compacted_revision: Some(KvRevision(1)),
            },
        )
        .expect("write stale allocator");

        let report = cluster_kv_active_watch_registration_report(&paths, KvRevision(5))
            .expect("active watch report");

        assert!(report.has_active);
        assert_eq!(
            report.allocator,
            Some(ClusterKvWatchAllocatorState {
                next_watch_id: 5,
                active_watch_count: Some(1),
                pruned_compacted_revision: Some(KvRevision(5)),
            })
        );
        let scan = report.scan.expect("scan report");
        assert_eq!(scan.retained, 1);
        assert_eq!(scan.removed, 1);
        assert_eq!(scan.retained_registrations[0].registration, retained);
        assert!(
            !paths.watch_path(stale.watch_id).exists(),
            "stale registration should be pruned by report scan"
        );
    }

    #[test]
    fn cluster_kv_watch_id_file_names_parse_only_watch_objects() {
        assert_eq!(
            cluster_kv_watch_id_from_file_name("watch-42.sobj"),
            Some(42)
        );
        assert_eq!(cluster_kv_watch_id_from_file_name("watch-.sobj"), None);
        assert_eq!(cluster_kv_watch_id_from_file_name("watch-42.tmp"), None);
        assert_eq!(cluster_kv_watch_id_from_file_name("other-42.sobj"), None);
    }

    #[test]
    fn cluster_kv_watch_registration_listing_ignores_invalid_files() {
        let root = temp_raft_root("sinomo-kv-watch-registration-list");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        std::fs::create_dir_all(&paths.watches).expect("watch dir");
        let first = ClusterKvWatchRegistration {
            watch_id: WatchId(3),
            prefix: "/svc/a/".to_string(),
            next_revision: KvRevision(2),
        };
        let second = ClusterKvWatchRegistration {
            watch_id: WatchId(5),
            prefix: "/svc/b/".to_string(),
            next_revision: KvRevision(4),
        };
        write_cluster_kv_watch_registration_file(&paths.watch_path(first.watch_id), &first)
            .expect("write first");
        write_cluster_kv_watch_registration_file(&paths.watch_path(second.watch_id), &second)
            .expect("write second");
        write_cluster_kv_watch_registration_file(
            &paths.watch_path(WatchId(7)),
            &ClusterKvWatchRegistration {
                watch_id: WatchId(1),
                prefix: "/svc/mismatch/".to_string(),
                next_revision: KvRevision(1),
            },
        )
        .expect("write mismatched");
        std::fs::write(paths.watches.join("watch-9.sobj"), b"not-a-sinomo-object")
            .expect("write corrupt");
        std::fs::write(paths.watches.join("ignore.tmp"), b"ignored").expect("write ignored");

        let mut registrations =
            list_cluster_kv_watch_registrations(&paths).expect("list registrations");
        registrations.sort_by_key(|registration| registration.watch_id);

        assert_eq!(registrations, vec![first, second]);
    }

    #[test]
    fn cluster_kv_watch_events_matching_registrations_filters_by_prefix_and_revision() {
        let registrations = vec![
            ClusterKvWatchRegistration {
                watch_id: WatchId(1),
                prefix: "/svc/a/".to_string(),
                next_revision: KvRevision(3),
            },
            ClusterKvWatchRegistration {
                watch_id: WatchId(2),
                prefix: "/svc/b/".to_string(),
                next_revision: KvRevision(5),
            },
        ];
        let events = vec![
            test_kv_put_event(2, "/svc/a/old", b"old"),
            test_kv_put_event(3, "/svc/a/current", b"current"),
            test_kv_put_event(5, "/svc/b/current", b"current"),
            test_kv_put_event(6, "/svc/c/ignored", b"ignored"),
        ];

        let matched = cluster_kv_watch_events_matching_registrations(&registrations, &events);

        assert_eq!(
            matched
                .iter()
                .map(|event| (event.revision.0, event.key.as_str()))
                .collect::<Vec<_>>(),
            vec![(3, "/svc/a/current"), (5, "/svc/b/current")]
        );
    }

    #[test]
    fn cluster_kv_watch_ids_matching_events_are_deduped_and_ordered() {
        let registrations = vec![
            ClusterKvWatchRegistration {
                watch_id: WatchId(9),
                prefix: "/svc/a/".to_string(),
                next_revision: KvRevision(2),
            },
            ClusterKvWatchRegistration {
                watch_id: WatchId(3),
                prefix: "/svc/a/".to_string(),
                next_revision: KvRevision(4),
            },
            ClusterKvWatchRegistration {
                watch_id: WatchId(7),
                prefix: "/svc/b/".to_string(),
                next_revision: KvRevision(5),
            },
        ];
        let events = vec![
            test_kv_put_event(3, "/svc/a/one", b"one"),
            test_kv_put_event(5, "/svc/a/two", b"two"),
            test_kv_put_event(5, "/svc/b/three", b"three"),
        ];

        assert_eq!(
            cluster_kv_watch_ids_matching_events(&registrations, &events),
            vec![WatchId(3), WatchId(7), WatchId(9)]
        );
    }

    fn test_kv_snapshot_with_events(events: Vec<KvEvent>) -> KvSnapshot {
        KvSnapshot {
            revision: events
                .iter()
                .map(|event| event.revision)
                .max()
                .unwrap_or(KvRevision::ZERO),
            compacted_revision: KvRevision::ZERO,
            entries: Vec::new(),
            leases: Vec::new(),
            events,
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        }
    }

    fn test_kv_put_event(revision: u64, key: &str, value: &[u8]) -> KvEvent {
        KvEvent {
            revision: KvRevision(revision),
            key: key.to_string(),
            kind: KvEventKind::Put {
                value: value.to_vec(),
            },
        }
    }

    fn test_kv_delete_event(revision: u64, key: &str) -> KvEvent {
        KvEvent {
            revision: KvRevision(revision),
            key: key.to_string(),
            kind: KvEventKind::Delete,
        }
    }

    fn put_test_prefix_keys(store: &mut InProcessKvStore, prefix: &str, count: usize) {
        for index in 0..count {
            let key = format!("{prefix}{index:05}");
            store.put(key, vec![index as u8], None).expect("put");
        }
    }

    fn put_test_lease_keys(
        store: &mut InProcessKvStore,
        prefix: &str,
        count: usize,
        lease_id: LeaseId,
    ) {
        for index in 0..count {
            let key = format!("{prefix}{index:05}");
            store
                .put(key, vec![index as u8], Some(lease_id))
                .expect("leased put");
        }
    }

    #[test]
    fn write_object_file_skips_identical_and_rewrites_after_external_change() {
        let _guard = OBJECT_FILE_WRITE_MARK_CACHE_TEST_MUTEX
            .lock()
            .expect("object mark cache mutex");
        // Unique path so the test is independent of any shared state.
        let root = sinomo_testdir::TestDir::new("sinomo-kv-objfile-guard");
        let path = root.join("obj.sobj");

        let record = TestRecord {
            name: "alpha".to_string(),
            count: 7,
        };
        write_object_file(&path, &record).expect("initial write");
        let mtime_after_write = std::fs::metadata(&path)
            .expect("metadata")
            .modified()
            .expect("mtime");

        // An identical re-write takes the fast path and leaves the file untouched.
        write_object_file(&path, &record).expect("identical re-write");
        assert_eq!(
            std::fs::metadata(&path)
                .expect("metadata")
                .modified()
                .expect("mtime"),
            mtime_after_write,
            "an identical re-write must be skipped without rewriting the file"
        );

        // Another writer replaces the content behind our back with the same byte
        // length. This must be detected by the file-identity guard, not just length.
        let original_len = std::fs::metadata(&path).expect("metadata").len() as usize;
        let replacement = vec![b'x'; original_len];
        let replacement_path = root.join("replacement.sobj");
        std::fs::write(&replacement_path, replacement).expect("external write");
        std::fs::rename(&replacement_path, &path).expect("external replace");

        // Writing our content again must detect the change via the stat guard, fall
        // back to read + compare, and actually rewrite -- never falsely skip.
        write_object_file(&path, &record).expect("rewrite after external change");
        let restored: TestRecord = read_object_file(&path).expect("read back");
        assert_eq!(
            restored, record,
            "a file changed since our last write must be rewritten, not skipped"
        );
    }

    #[test]
    fn object_file_write_mark_cache_retains_recent_entry_at_capacity() {
        let _guard = OBJECT_FILE_WRITE_MARK_CACHE_TEST_MUTEX
            .lock()
            .expect("object mark cache mutex");
        LAST_WRITTEN_OBJECT_FILES.clear();
        LAST_WRITTEN_OBJECT_FILES.reset_clock();
        let hash = blake3::hash(b"stable");
        let hot_path = PathBuf::from("/sinomo-kv-object-mark-lru/000-hot.sobj");
        for index in 0..FILE_CACHE_CAPACITY.saturating_sub(1) {
            LAST_WRITTEN_OBJECT_FILES.record_mark(
                &PathBuf::from(format!(
                    "/sinomo-kv-object-mark-lru/100-quiet-{index:04}.sobj"
                )),
                hash,
                6,
                Some(SystemTime::UNIX_EPOCH),
                index as u64,
            );
        }
        LAST_WRITTEN_OBJECT_FILES.record_mark(
            &hot_path,
            hash,
            6,
            Some(SystemTime::UNIX_EPOCH),
            FILE_CACHE_CAPACITY as u64,
        );
        assert!(
            LAST_WRITTEN_OBJECT_FILES.refresh(&hot_path),
            "looking up the hot object write mark should refresh its recency"
        );

        LAST_WRITTEN_OBJECT_FILES.record_mark(
            &PathBuf::from("/sinomo-kv-object-mark-lru/999-extra.sobj"),
            hash,
            6,
            Some(SystemTime::UNIX_EPOCH),
            (FILE_CACHE_CAPACITY + 1) as u64,
        );

        assert!(
            LAST_WRITTEN_OBJECT_FILES.refresh(&hot_path),
            "recent object write mark should survive capacity churn"
        );
        LAST_WRITTEN_OBJECT_FILES.retain_not_under_root(Path::new("/sinomo-kv-object-mark-lru"));
    }

    #[test]
    fn write_object_file_cleans_temp_file_after_replace_failure() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-objfile-temp-cleanup");
        let path = root.join("obj.sobj");
        std::fs::create_dir(&path).expect("target directory");

        let record = TestRecord {
            name: "alpha".to_string(),
            count: 7,
        };
        let error = write_object_file(&path, &record).expect_err("directory replace should fail");
        assert!(
            error.to_string().contains("obj.sobj"),
            "unexpected error: {error}"
        );
        let leftovers = std::fs::read_dir(&root)
            .expect("read temp dir")
            .filter_map(|entry| entry.ok())
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(".obj.sobj.tmp-"))
            })
            .count();
        assert_eq!(
            leftovers, 0,
            "failed object replacement should not leave staged temp files"
        );
    }

    #[test]
    fn read_optional_object_returns_none_only_for_missing_file() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-optional-objfile");
        let missing_path = root.join("missing.sobj");
        assert_eq!(
            read_optional_object::<TestRecord>(&missing_path).expect("missing optional object"),
            None
        );

        let record = TestRecord {
            name: "alpha".to_string(),
            count: 7,
        };
        let object_path = root.join("record.sobj");
        write_object_file(&object_path, &record).expect("write object");
        assert_eq!(
            read_optional_object::<TestRecord>(&object_path).expect("present optional object"),
            Some(record)
        );

        let directory_path = root.join("directory.sobj");
        std::fs::create_dir(&directory_path).expect("directory");
        let error =
            read_optional_object::<TestRecord>(&directory_path).expect_err("directory is not none");
        assert!(
            error.to_string().contains("directory.sobj"),
            "present unreadable objects should stay errors, got {error}"
        );
    }

    #[test]
    fn serde_values_use_sinomo_object() {
        let mut store = InProcessKvStore::new();
        let record = TestRecord {
            name: "alpha".to_string(),
            count: 7,
        };

        store
            .put_serde("/typed/object", &record, None)
            .expect("put object value");
        let object_entry = store.get("/typed/object").expect("object entry");
        assert!(object_entry.value.starts_with(sinomo_object::MAGIC));
        assert_eq!(
            store
                .get_serde::<TestRecord>("/typed/object")
                .expect("decode object"),
            Some(record)
        );
    }

    #[test]
    fn range_prefix_uses_ordered_bounds_and_enforces_limit() {
        let mut store = InProcessKvStore::new();
        for key in [
            "/apps/service/a",
            "/apps/service/b",
            "/apps/servicez/not-a-child",
            "/apps/servicf/not-a-child",
            "/other/service/c",
        ] {
            store.put(key, key.as_bytes().to_vec(), None).expect("put");
        }

        let entries = store.range_prefix("/apps/service/").expect("range prefix");
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.key.as_str())
                .collect::<Vec<_>>(),
            vec!["/apps/service/a", "/apps/service/b"]
        );

        let error = store
            .range_prefix_limited("/apps/service/", 1)
            .expect_err("range limit");
        assert_eq!(
            error,
            KvError::RangeLimit {
                prefix: "/apps/service/".to_string(),
                max_entries: 1,
            }
        );

        let error = store
            .range_prefix_limited_by_payload_bytes("/apps/service/", 4, "/apps/service/a".len())
            .expect_err("range payload limit");
        assert_eq!(
            error,
            KvError::RangePayloadLimit {
                prefix: "/apps/service/".to_string(),
                observed_bytes: "/apps/service/a".len() + "/apps/service/a".len(),
                max_bytes: "/apps/service/a".len(),
            }
        );
    }

    #[test]
    fn typed_range_prefix_reads_enforce_entry_and_payload_limits() {
        let mut store = InProcessKvStore::new();
        for key in ["/apps/typed/a", "/apps/typed/b"] {
            store.put_serde(key, &key.to_string(), None).expect("put");
        }

        let values = store
            .range_prefix_serde_limited_by_payload_bytes::<String>("/apps/typed/", 2, usize::MAX)
            .expect("typed range");
        assert_eq!(
            values,
            vec!["/apps/typed/a".to_string(), "/apps/typed/b".to_string()]
        );

        assert_eq!(
            store
                .range_prefix_serde_limited_by_payload_bytes::<String>(
                    "/apps/typed/",
                    1,
                    usize::MAX,
                )
                .expect_err("entry limit"),
            KvError::RangeLimit {
                prefix: "/apps/typed/".to_string(),
                max_entries: 1,
            }
        );

        let error = store
            .range_prefix_serde_limited_by_payload_bytes::<String>("/apps/typed/", 2, 1)
            .expect_err("payload limit");
        assert!(matches!(
            error,
            KvError::RangePayloadLimit {
                ref prefix,
                max_bytes: 1,
                ..
            } if prefix == "/apps/typed/"
        ));
    }

    #[test]
    fn snapshot_point_and_prefix_reads_preserve_store_semantics() {
        let entry = |key: &str, value: &[u8]| KvEntry {
            key: key.to_string(),
            value: value.to_vec(),
            create_revision: KvRevision(1),
            modify_revision: KvRevision(1),
            version: KvVersion(1),
            lease_id: None,
        };
        let sorted = KvSnapshot {
            revision: KvRevision(3),
            compacted_revision: KvRevision::ZERO,
            entries: vec![
                entry("/apps/service/a", b"a"),
                entry("/apps/service/b", b"b"),
                entry("/apps/servicez/not-child", b"z"),
                entry("/other/service/c", b"c"),
            ],
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };

        assert_eq!(
            sorted.get("/apps/service/b").expect("point read").value,
            b"b"
        );
        assert!(sorted.get("/apps/service/missing").is_none());
        assert_eq!(
            sorted
                .range_prefix("/apps/service/")
                .expect("range prefix")
                .into_iter()
                .map(|entry| entry.key)
                .collect::<Vec<_>>(),
            vec!["/apps/service/a", "/apps/service/b"]
        );
        assert_eq!(
            sorted
                .prefix_entries("/apps/service/")
                .map(|entry| entry.key.as_str())
                .collect::<Vec<_>>(),
            vec!["/apps/service/a", "/apps/service/b"]
        );

        let unsorted = KvSnapshot {
            entries: vec![
                entry("/apps/service/b", b"b"),
                entry("/apps/service/a", b"stale-a"),
                entry("/other/service/c", b"c"),
                entry("/apps/service/a", b"a"),
            ],
            ..sorted
        }
        .canonicalized();
        assert_eq!(
            unsorted
                .entries
                .iter()
                .map(|entry| entry.key.as_str())
                .collect::<Vec<_>>(),
            vec!["/apps/service/a", "/apps/service/b", "/other/service/c"]
        );
        assert_eq!(
            unsorted.get("/apps/service/a").expect("point read").value,
            b"a"
        );
        assert_eq!(
            unsorted
                .range_prefix("/apps/service/")
                .expect("range prefix")
                .into_iter()
                .map(|entry| entry.key)
                .collect::<Vec<_>>(),
            vec!["/apps/service/a", "/apps/service/b"]
        );
        assert_eq!(
            unsorted
                .range_prefix_limited("/apps/service/", 1)
                .expect_err("range limit"),
            KvError::RangeLimit {
                prefix: "/apps/service/".to_string(),
                max_entries: 1,
            }
        );
    }

    #[test]
    fn snapshot_resource_validation_rejects_oversized_entry_values() {
        let snapshot = KvSnapshot {
            revision: KvRevision(1),
            compacted_revision: KvRevision::ZERO,
            entries: vec![KvEntry {
                key: "/snapshot/large-entry".to_string(),
                value: vec![0_u8; MAX_KV_VALUE_BYTES + 1],
                create_revision: KvRevision(1),
                modify_revision: KvRevision(1),
                version: KvVersion(1),
                lease_id: None,
            }],
            leases: Vec::new(),
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };

        assert_eq!(
            snapshot
                .validate_resource_bounds()
                .expect_err("entry value limit"),
            KvError::ValueTooLarge {
                actual_bytes: MAX_KV_VALUE_BYTES + 1,
                max_bytes: MAX_KV_VALUE_BYTES,
            }
        );
    }

    #[test]
    fn snapshot_resource_validation_rejects_oversized_event_values() {
        let value = vec![0_u8; MAX_KV_VALUE_BYTES + 1];
        let snapshot = test_kv_snapshot_with_events(vec![test_kv_put_event(
            1,
            "/snapshot/large-event",
            &value,
        )]);

        assert_eq!(
            snapshot
                .validate_resource_bounds()
                .expect_err("event value limit"),
            KvError::ValueTooLarge {
                actual_bytes: MAX_KV_VALUE_BYTES + 1,
                max_bytes: MAX_KV_VALUE_BYTES,
            }
        );
    }

    #[test]
    fn snapshot_resource_validation_rejects_over_retained_event_limit() {
        let events = (0..=MAX_RETAINED_EVENTS)
            .map(|index| test_kv_delete_event(index as u64 + 1, "/snapshot/event"))
            .collect::<Vec<_>>();
        let snapshot = test_kv_snapshot_with_events(events);

        assert_eq!(
            snapshot
                .validate_resource_bounds()
                .expect_err("retained event limit"),
            KvError::SnapshotEventLimit {
                observed_events: MAX_RETAINED_EVENTS + 1,
                max_events: MAX_RETAINED_EVENTS,
            }
        );
    }

    #[test]
    fn snapshot_rpc_decode_rejects_over_retained_event_limit() {
        let events = (0..=MAX_RETAINED_EVENTS)
            .map(|index| test_kv_delete_event(index as u64 + 1, "/snapshot/rpc-event"))
            .collect::<Vec<_>>();
        let snapshot = test_kv_snapshot_with_events(events);
        let body = encode_cluster_kv_rpc_body(&KvLocalRead {
            revision: snapshot.revision,
            observed_term: 1,
            applied_index: 1,
            known_leader: None,
            value: snapshot,
        })
        .expect("encode snapshot body");

        assert_eq!(
            decode_cluster_kv_local_snapshot_rpc_body(&body).expect_err("snapshot event limit"),
            KvError::SnapshotEventLimit {
                observed_events: MAX_RETAINED_EVENTS + 1,
                max_events: MAX_RETAINED_EVENTS,
            }
        );
    }

    #[test]
    fn put_rejects_values_larger_than_metadata_limit() {
        let mut store = InProcessKvStore::new();
        let error = store
            .put("/large/value", vec![0_u8; MAX_KV_VALUE_BYTES + 1], None)
            .expect_err("value limit");

        assert_eq!(
            error,
            KvError::ValueTooLarge {
                actual_bytes: MAX_KV_VALUE_BYTES + 1,
                max_bytes: MAX_KV_VALUE_BYTES,
            }
        );
        assert!(store.get("/large/value").is_none());
        assert_eq!(store.revision(), KvRevision::ZERO);
    }

    #[test]
    fn txn_rejects_large_values_without_partial_apply() {
        let mut store = InProcessKvStore::new();
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");

        let error = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    },
                    KvOp::Put {
                        key: "/large/value".to_string(),
                        value: vec![0_u8; MAX_KV_VALUE_BYTES + 1],
                        lease_id: None,
                    },
                ],
                failure: Vec::new(),
            })
            .expect_err("value limit aborts txn");

        assert_eq!(
            error,
            KvError::ValueTooLarge {
                actual_bytes: MAX_KV_VALUE_BYTES + 1,
                max_bytes: MAX_KV_VALUE_BYTES,
            }
        );
        assert_eq!(
            store.get("/config/a").expect("existing value").value,
            b"old"
        );
        assert!(store.get("/large/value").is_none());
        assert_eq!(store.revision(), KvRevision(1));
    }

    #[test]
    fn txn_rejects_aggregate_payload_over_command_budget() {
        let mut store = InProcessKvStore::new();
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        let first_value = vec![0_u8; MAX_KV_VALUE_BYTES];
        let second_value = vec![0_u8; MAX_KV_VALUE_BYTES];
        let expected_bytes =
            first_value.len() + second_value.len() + "/payload/one".len() + "/payload/two".len();

        let error = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/payload/one".to_string(),
                        value: first_value,
                        lease_id: None,
                    },
                    KvOp::Put {
                        key: "/payload/two".to_string(),
                        value: second_value,
                        lease_id: None,
                    },
                ],
                failure: Vec::new(),
            })
            .expect_err("aggregate payload limit");

        assert_eq!(
            error,
            KvError::CommandPayloadTooLarge {
                actual_bytes: expected_bytes,
                max_bytes: MAX_KV_COMMAND_PAYLOAD_BYTES,
            }
        );
        assert!(store.get("/payload/one").is_none());
        assert!(store.get("/payload/two").is_none());
        assert_eq!(
            store.get("/config/a").expect("existing value").value,
            b"old"
        );
        assert_eq!(store.revision(), KvRevision(1));
    }

    #[test]
    fn txn_rejects_large_compare_payloads() {
        let mut store = InProcessKvStore::new();
        let first_value = vec![0_u8; MAX_KV_VALUE_BYTES];
        let second_value = vec![0_u8; MAX_KV_VALUE_BYTES];
        let expected_bytes =
            first_value.len() + second_value.len() + "/compare/one".len() + "/compare/two".len();

        let error = store
            .txn(KvTxn {
                compares: vec![
                    KvCompare::ValueEquals {
                        key: "/compare/one".to_string(),
                        value: first_value,
                    },
                    KvCompare::ValueEquals {
                        key: "/compare/two".to_string(),
                        value: second_value,
                    },
                ],
                success: Vec::new(),
                failure: Vec::new(),
            })
            .expect_err("compare payload limit");

        assert_eq!(
            error,
            KvError::CommandPayloadTooLarge {
                actual_bytes: expected_bytes,
                max_bytes: MAX_KV_COMMAND_PAYLOAD_BYTES,
            }
        );
        assert_eq!(store.revision(), KvRevision::ZERO);
    }

    #[test]
    fn delete_prefix_uses_ordered_bounds() {
        let mut store = InProcessKvStore::new();
        for key in [
            "/apps/service/a",
            "/apps/service/b",
            "/apps/servicez/not-a-child",
            "/apps/servicf/not-a-child",
        ] {
            store.put(key, key.as_bytes().to_vec(), None).expect("put");
        }

        let response = store
            .apply_op(KvOp::DeletePrefix {
                prefix: "/apps/service/".to_string(),
            })
            .expect("delete prefix");

        assert!(matches!(
            response,
            KvOpResponse::DeletePrefix {
                deleted_count: 2,
                ..
            }
        ));
        assert!(store.get("/apps/service/a").is_none());
        assert!(store.get("/apps/service/b").is_none());
        assert!(store.get("/apps/servicez/not-a-child").is_some());
        assert!(store.get("/apps/servicf/not-a-child").is_some());
    }

    #[test]
    fn delete_prefix_rejects_oversized_prefix_without_partial_apply() {
        let mut store = InProcessKvStore::new();
        put_test_prefix_keys(&mut store, "/huge/", MAX_DELETE_PREFIX_KEYS + 1);
        store
            .put("/other/key", b"keep".to_vec(), None)
            .expect("outside put");
        let revision_before = store.revision();

        let error = store
            .apply_op(KvOp::DeletePrefix {
                prefix: "/huge/".to_string(),
            })
            .expect_err("delete-prefix limit");

        assert_eq!(
            error,
            KvError::DeletePrefixLimit {
                prefix: "/huge/".to_string(),
                observed_keys: MAX_DELETE_PREFIX_KEYS + 1,
                max_keys: MAX_DELETE_PREFIX_KEYS,
            }
        );
        assert_eq!(store.revision(), revision_before);
        assert!(store.get("/huge/00000").is_some());
        assert!(
            store
                .get(&format!("/huge/{:05}", MAX_DELETE_PREFIX_KEYS))
                .is_some()
        );
        assert!(store.get("/other/key").is_some());
    }

    #[test]
    fn txn_rejects_delete_prefix_over_mutation_budget_without_partial_apply() {
        let mut store = InProcessKvStore::new();
        put_test_prefix_keys(&mut store, "/huge/", MAX_DELETE_PREFIX_KEYS);
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        let revision_before = store.revision();

        let error = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    },
                    KvOp::DeletePrefix {
                        prefix: "/huge/".to_string(),
                    },
                ],
                failure: Vec::new(),
            })
            .expect_err("mutation budget aborts txn");

        assert_eq!(
            error,
            KvError::MutationEventLimit {
                observed_events: MAX_KV_MUTATION_EVENTS_PER_COMMAND + 1,
                max_events: MAX_KV_MUTATION_EVENTS_PER_COMMAND,
            }
        );
        assert_eq!(store.revision(), revision_before);
        assert_eq!(
            store.get("/config/a").expect("existing value").value,
            b"old"
        );
        assert!(store.get("/huge/00000").is_some());
        assert!(
            store
                .get(&format!("/huge/{:05}", MAX_DELETE_PREFIX_KEYS - 1))
                .is_some()
        );
    }

    #[test]
    fn txn_stable_put_does_not_consume_mutation_budget_before_delete_prefix() {
        let mut store = InProcessKvStore::new();
        put_test_prefix_keys(&mut store, "/huge/", MAX_DELETE_PREFIX_KEYS);
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        let revision_before = store.revision();

        let response = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"old".to_vec(),
                        lease_id: None,
                    },
                    KvOp::DeletePrefix {
                        prefix: "/huge/".to_string(),
                    },
                ],
                failure: Vec::new(),
            })
            .expect("stable put should not consume mutation budget");

        assert!(response.succeeded);
        assert_eq!(
            response.responses,
            vec![
                KvOpResponse::Put {
                    key: "/config/a".to_string(),
                    revision: revision_before,
                },
                KvOpResponse::DeletePrefix {
                    prefix: "/huge/".to_string(),
                    deleted_count: MAX_DELETE_PREFIX_KEYS,
                },
            ]
        );
        assert_eq!(
            store.revision(),
            KvRevision(revision_before.0 + MAX_KV_MUTATION_EVENTS_PER_COMMAND as u64)
        );
        assert_eq!(store.get("/config/a").expect("stable entry").value, b"old");
        assert!(
            store
                .range_prefix("/huge/")
                .expect("range prefix")
                .is_empty()
        );
    }

    #[test]
    fn txn_delete_prefix_budget_accounts_for_prior_branch_deletes() {
        let mut store = InProcessKvStore::new();
        put_test_prefix_keys(&mut store, "/huge/", MAX_DELETE_PREFIX_KEYS);
        let revision_before = store.revision();

        let response = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Delete {
                        key: "/huge/00000".to_string(),
                    },
                    KvOp::DeletePrefix {
                        prefix: "/huge/".to_string(),
                    },
                ],
                failure: Vec::new(),
            })
            .expect("txn within mutation budget");

        assert!(response.succeeded);
        assert_eq!(
            response.responses,
            vec![
                KvOpResponse::Delete {
                    key: "/huge/00000".to_string(),
                    deleted: true,
                },
                KvOpResponse::DeletePrefix {
                    prefix: "/huge/".to_string(),
                    deleted_count: MAX_DELETE_PREFIX_KEYS - 1,
                },
            ]
        );
        assert_eq!(
            store.revision(),
            KvRevision(revision_before.0 + MAX_KV_MUTATION_EVENTS_PER_COMMAND as u64)
        );
        assert!(
            store
                .range_prefix("/huge/")
                .expect("range prefix")
                .is_empty()
        );
    }

    #[test]
    fn txn_delete_prefix_counts_reinserted_base_key_after_broader_delete() {
        let mut store = InProcessKvStore::new();
        store
            .put("/tree/existing", b"old".to_vec(), None)
            .expect("initial put");
        let revision_before = store.revision();

        let response = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::DeletePrefix {
                        prefix: "/tree/".to_string(),
                    },
                    KvOp::Put {
                        key: "/tree/existing".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    },
                    KvOp::DeletePrefix {
                        prefix: "/tree/existing".to_string(),
                    },
                ],
                failure: Vec::new(),
            })
            .expect("delete, reinsert, and delete again");

        assert_eq!(
            response.responses,
            vec![
                KvOpResponse::DeletePrefix {
                    prefix: "/tree/".to_string(),
                    deleted_count: 1,
                },
                KvOpResponse::Put {
                    key: "/tree/existing".to_string(),
                    revision: KvRevision(revision_before.0 + 2),
                },
                KvOpResponse::DeletePrefix {
                    prefix: "/tree/existing".to_string(),
                    deleted_count: 1,
                },
            ]
        );
        assert_eq!(store.revision(), KvRevision(revision_before.0 + 3));
        assert!(store.get("/tree/existing").is_none());
    }

    #[test]
    fn put_and_compare_swap_txn_updates_revision_and_version() {
        let mut store = InProcessKvStore::new();
        let rev1 = store.put("/config/a", b"old".to_vec(), None).expect("put");
        let response = store
            .txn(KvTxn {
                compares: vec![KvCompare::ValueEquals {
                    key: "/config/a".to_string(),
                    value: b"old".to_vec(),
                }],
                success: vec![KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"new".to_vec(),
                    lease_id: None,
                }],
                failure: vec![KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"failed".to_vec(),
                    lease_id: None,
                }],
            })
            .expect("txn");

        let entry = store.get("/config/a").expect("entry");
        assert_eq!(rev1, KvRevision(1));
        assert!(response.succeeded);
        assert_eq!(entry.value, b"new");
        assert_eq!(entry.create_revision, KvRevision(1));
        assert_eq!(entry.modify_revision, KvRevision(2));
        assert_eq!(entry.version, KvVersion(2));
    }

    #[test]
    fn txn_error_does_not_partially_apply_ops() {
        let mut store = InProcessKvStore::new();
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");

        let error = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    },
                    KvOp::Put {
                        key: "/config/b".to_string(),
                        value: b"bad-lease".to_vec(),
                        lease_id: Some(LeaseId(99)),
                    },
                ],
                failure: Vec::new(),
            })
            .expect_err("unknown lease aborts txn");

        assert_eq!(
            error,
            KvError::UnknownLease {
                lease_id: LeaseId(99)
            }
        );
        assert_eq!(store.revision(), KvRevision(1));
        assert_eq!(
            store.get("/config/a").expect("existing value").value,
            b"old"
        );
        assert!(store.get("/config/b").is_none());
    }

    #[test]
    fn txn_empty_selected_branch_response_is_read_only() {
        let mut store = InProcessKvStore::new();
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        let revision_before = store.revision();

        let response = store
            .txn_response_if_selected_branch_empty(&KvTxn {
                compares: vec![KvCompare::Missing {
                    key: "/config/a".to_string(),
                }],
                success: vec![KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"new".to_vec(),
                    lease_id: None,
                }],
                failure: Vec::new(),
            })
            .expect("empty selected branch");

        assert_eq!(
            response,
            Some(KvTxnResponse {
                succeeded: false,
                revision: revision_before,
                responses: Vec::new(),
            })
        );
        assert_eq!(store.revision(), revision_before);
        assert_eq!(store.get("/config/a").expect("entry").value, b"old");

        assert_eq!(
            store
                .txn_response_if_selected_branch_empty(&KvTxn {
                    compares: vec![KvCompare::Exists {
                        key: "/config/a".to_string(),
                    }],
                    success: vec![KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    }],
                    failure: Vec::new(),
                })
                .expect("mutating selected branch"),
            None
        );
        assert_eq!(store.revision(), revision_before);
        assert_eq!(store.get("/config/a").expect("entry").value, b"old");
    }

    #[test]
    fn txn_no_effect_selected_branch_response_is_read_only() {
        let mut store = InProcessKvStore::new();
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(7),
                ttl_ticks: 10,
            })
            .expect("lease grant");
        let revision_before = store.revision();

        let response = store
            .txn_response_if_selected_branch_no_effect(&KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"old".to_vec(),
                        lease_id: None,
                    },
                    KvOp::Delete {
                        key: "/missing".to_string(),
                    },
                    KvOp::DeletePrefix {
                        prefix: "/missing-prefix/".to_string(),
                    },
                    KvOp::LeaseGrant {
                        lease_id: LeaseId(7),
                        ttl_ticks: 10,
                    },
                    KvOp::LeaseKeepAlive {
                        lease_id: LeaseId(7),
                    },
                    KvOp::LeaseRevoke {
                        lease_id: LeaseId(99),
                    },
                ],
                failure: vec![KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"failed".to_vec(),
                    lease_id: None,
                }],
            })
            .expect("no-effect selected branch");

        assert_eq!(
            response,
            Some(KvTxnResponse {
                succeeded: true,
                revision: revision_before,
                responses: vec![
                    KvOpResponse::Put {
                        key: "/config/a".to_string(),
                        revision: revision_before,
                    },
                    KvOpResponse::Delete {
                        key: "/missing".to_string(),
                        deleted: false,
                    },
                    KvOpResponse::DeletePrefix {
                        prefix: "/missing-prefix/".to_string(),
                        deleted_count: 0,
                    },
                    KvOpResponse::LeaseGrant {
                        lease_id: LeaseId(7),
                    },
                    KvOpResponse::LeaseKeepAlive {
                        lease_id: LeaseId(7),
                    },
                    KvOpResponse::LeaseRevoke {
                        lease_id: LeaseId(99),
                        deleted_count: 0,
                    },
                ],
            })
        );
        assert_eq!(store.revision(), revision_before);
        assert_eq!(store.get("/config/a").expect("entry").value, b"old");

        assert_eq!(
            store
                .txn_response_if_selected_branch_no_effect(&KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::Delete {
                        key: "/config/a".to_string(),
                    }],
                    failure: Vec::new(),
                })
                .expect("mutating delete"),
            None
        );
        assert_eq!(
            store
                .txn_response_if_selected_branch_no_effect(&KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    }],
                    failure: Vec::new(),
                })
                .expect("changed put value"),
            None
        );
        assert_eq!(
            store
                .txn_response_if_selected_branch_no_effect(&KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"old".to_vec(),
                        lease_id: Some(LeaseId(7)),
                    }],
                    failure: Vec::new(),
                })
                .expect("changed put lease"),
            None
        );

        store.tick_leases(1).expect("age lease");
        assert_eq!(
            store
                .txn_response_if_selected_branch_no_effect(&KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::LeaseKeepAlive {
                        lease_id: LeaseId(7),
                    }],
                    failure: Vec::new(),
                })
                .expect("mutating keepalive"),
            None
        );
        assert_eq!(
            store
                .txn_response_if_selected_branch_no_effect(&KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::LeaseGrant {
                        lease_id: LeaseId(7),
                        ttl_ticks: 10,
                    }],
                    failure: Vec::new(),
                })
                .expect("mutating lease grant refresh"),
            None
        );
        store
            .apply_op(KvOp::LeaseKeepAlive {
                lease_id: LeaseId(7),
            })
            .expect("refresh lease");
        assert_eq!(
            store
                .txn_response_if_selected_branch_no_effect(&KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::LeaseGrant {
                        lease_id: LeaseId(7),
                        ttl_ticks: 20,
                    }],
                    failure: Vec::new(),
                })
                .expect("changed lease ttl"),
            None
        );

        let error = store
            .txn_response_if_selected_branch_no_effect(&KvTxn {
                compares: Vec::new(),
                success: vec![KvOp::Put {
                    key: "/too-large".to_string(),
                    value: vec![0_u8; MAX_KV_VALUE_BYTES + 1],
                    lease_id: None,
                }],
                failure: Vec::new(),
            })
            .expect_err("no-effect preflight still validates payloads");
        assert_eq!(
            error,
            KvError::ValueTooLarge {
                actual_bytes: MAX_KV_VALUE_BYTES + 1,
                max_bytes: MAX_KV_VALUE_BYTES,
            }
        );
    }

    #[test]
    fn txn_skips_no_effect_ops_inside_mixed_selected_branch() {
        let mut store = InProcessKvStore::new();
        store
            .put("/config/stable", b"old".to_vec(), None)
            .expect("initial put");
        let revision_before = store.revision();
        let watch_id = store
            .watch_prefix("/config/", revision_before.next())
            .expect("watch future config changes");

        let response = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/stable".to_string(),
                        value: b"old".to_vec(),
                        lease_id: None,
                    },
                    KvOp::Put {
                        key: "/config/changed".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    },
                ],
                failure: Vec::new(),
            })
            .expect("mixed txn");

        assert_eq!(
            response,
            KvTxnResponse {
                succeeded: true,
                revision: revision_before.next(),
                responses: vec![
                    KvOpResponse::Put {
                        key: "/config/stable".to_string(),
                        revision: revision_before,
                    },
                    KvOpResponse::Put {
                        key: "/config/changed".to_string(),
                        revision: revision_before.next(),
                    },
                ],
            }
        );
        assert_eq!(
            store.revision(),
            revision_before.next(),
            "mixed txns should not allocate a revision for stable no-effect ops"
        );
        assert_eq!(
            store.get("/config/stable").expect("stable entry").version,
            KvVersion(1),
            "stable no-effect put should not rewrite entry metadata"
        );
        let events = store.drain_watch(watch_id).expect("watch events");
        assert_eq!(
            events
                .iter()
                .map(|event| event.key.as_str())
                .collect::<Vec<_>>(),
            vec!["/config/changed"],
            "stable no-effect ops inside mixed txns should not emit watch events"
        );
    }

    #[test]
    fn op_no_effect_response_is_read_only_and_validated() {
        let mut store = InProcessKvStore::new();
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(7),
                ttl_ticks: 10,
            })
            .expect("lease grant");
        let revision_before = store.revision();

        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"old".to_vec(),
                    lease_id: None,
                })
                .expect("stable put"),
            Some(KvOpResponse::Put {
                key: "/config/a".to_string(),
                revision: revision_before,
            })
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::Delete {
                    key: "/missing".to_string(),
                })
                .expect("missing delete"),
            Some(KvOpResponse::Delete {
                key: "/missing".to_string(),
                deleted: false,
            })
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::DeletePrefix {
                    prefix: "/missing-prefix/".to_string(),
                })
                .expect("empty delete prefix"),
            Some(KvOpResponse::DeletePrefix {
                prefix: "/missing-prefix/".to_string(),
                deleted_count: 0,
            })
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::LeaseGrant {
                    lease_id: LeaseId(7),
                    ttl_ticks: 10,
                })
                .expect("stable lease grant"),
            Some(KvOpResponse::LeaseGrant {
                lease_id: LeaseId(7),
            })
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::LeaseRevoke {
                    lease_id: LeaseId(99),
                })
                .expect("missing lease revoke"),
            Some(KvOpResponse::LeaseRevoke {
                lease_id: LeaseId(99),
                deleted_count: 0,
            })
        );
        assert_eq!(store.revision(), revision_before);
        assert_eq!(store.get("/config/a").expect("entry").value, b"old");

        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::Delete {
                    key: "/config/a".to_string(),
                })
                .expect("mutating delete"),
            None
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"new".to_vec(),
                    lease_id: None,
                })
                .expect("changed put value"),
            None
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"old".to_vec(),
                    lease_id: Some(LeaseId(7)),
                })
                .expect("changed put lease"),
            None
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::LeaseGrant {
                    lease_id: LeaseId(7),
                    ttl_ticks: 20,
                })
                .expect("changed lease grant"),
            None
        );
        store.tick_leases(1).expect("age lease");
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::LeaseGrant {
                    lease_id: LeaseId(7),
                    ttl_ticks: 10,
                })
                .expect("aged lease grant"),
            None
        );
        assert_eq!(
            store
                .op_response_if_no_effect(&KvOp::LeaseKeepAlive {
                    lease_id: LeaseId(99),
                })
                .expect_err("unknown keepalive"),
            KvError::UnknownLease {
                lease_id: LeaseId(99),
            }
        );
    }

    #[test]
    fn txn_rejects_oversized_compares_and_branches() {
        let mut store = InProcessKvStore::new();
        let compares = (0..=MAX_KV_TXN_COMPARES)
            .map(|index| KvCompare::Missing {
                key: format!("/compare/{index}"),
            })
            .collect::<Vec<_>>();

        let error = store
            .txn(KvTxn {
                compares,
                success: Vec::new(),
                failure: Vec::new(),
            })
            .expect_err("compare limit");
        assert_eq!(
            error,
            KvError::TxnLimit {
                compares: MAX_KV_TXN_COMPARES + 1,
                success_ops: 0,
                failure_ops: 0,
                max_compares: MAX_KV_TXN_COMPARES,
                max_ops_per_branch: MAX_KV_TXN_OPS_PER_BRANCH,
            }
        );

        let failure = (0..=MAX_KV_TXN_OPS_PER_BRANCH)
            .map(|index| KvOp::Delete {
                key: format!("/unused/failure/{index}"),
            })
            .collect::<Vec<_>>();
        let error = store
            .txn(KvTxn {
                compares: vec![KvCompare::Missing {
                    key: "/selected/success".to_string(),
                }],
                success: Vec::new(),
                failure,
            })
            .expect_err("unselected branch still counts");
        assert_eq!(
            error,
            KvError::TxnLimit {
                compares: 1,
                success_ops: 0,
                failure_ops: MAX_KV_TXN_OPS_PER_BRANCH + 1,
                max_compares: MAX_KV_TXN_COMPARES,
                max_ops_per_branch: MAX_KV_TXN_OPS_PER_BRANCH,
            }
        );
    }

    #[test]
    fn bounded_txn_success_op_reports_success_branch_limit() {
        let mut ops = (0..MAX_KV_TXN_OPS_PER_BRANCH)
            .map(|index| KvOp::Delete {
                key: format!("/success/{index}"),
            })
            .collect::<Vec<_>>();

        let error = push_bounded_txn_success_op(
            &mut ops,
            KvOp::Delete {
                key: "/success/overflow".to_string(),
            },
        )
        .expect_err("success branch limit");

        assert_eq!(ops.len(), MAX_KV_TXN_OPS_PER_BRANCH);
        assert_eq!(
            error,
            KvError::TxnLimit {
                compares: 0,
                success_ops: MAX_KV_TXN_OPS_PER_BRANCH + 1,
                failure_ops: 0,
                max_compares: MAX_KV_TXN_COMPARES,
                max_ops_per_branch: MAX_KV_TXN_OPS_PER_BRANCH,
            }
        );
    }

    #[test]
    fn txn_preflight_tracks_lease_state_without_partial_apply() {
        let mut store = InProcessKvStore::new();
        for index in 1..=MAX_ACTIVE_LEASES {
            store
                .apply_op(KvOp::LeaseGrant {
                    lease_id: LeaseId(index as u64),
                    ttl_ticks: 10,
                })
                .expect("lease grant");
        }

        let replacement_lease = LeaseId((MAX_ACTIVE_LEASES + 1) as u64);
        let response = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::LeaseRevoke {
                        lease_id: LeaseId(1),
                    },
                    KvOp::LeaseGrant {
                        lease_id: replacement_lease,
                        ttl_ticks: 20,
                    },
                    KvOp::Put {
                        key: "/leased/replacement".to_string(),
                        value: b"ok".to_vec(),
                        lease_id: Some(replacement_lease),
                    },
                ],
                failure: Vec::new(),
            })
            .expect("revoke then grant");
        assert!(response.succeeded);
        assert!(!store.leases.contains_key(&LeaseId(1)));
        assert!(store.leases.contains_key(&replacement_lease));
        assert_eq!(
            store
                .get("/leased/replacement")
                .expect("replacement entry")
                .lease_id,
            Some(replacement_lease)
        );

        let rejected_lease = LeaseId((MAX_ACTIVE_LEASES + 2) as u64);
        let error = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::LeaseGrant {
                        lease_id: rejected_lease,
                        ttl_ticks: 20,
                    },
                    KvOp::LeaseRevoke {
                        lease_id: LeaseId(2),
                    },
                ],
                failure: Vec::new(),
            })
            .expect_err("grant before revoke hits lease limit");
        assert_eq!(
            error,
            KvError::LeaseLimit {
                max: MAX_ACTIVE_LEASES
            }
        );
        assert!(store.leases.contains_key(&LeaseId(2)));
        assert!(!store.leases.contains_key(&rejected_lease));
    }

    #[test]
    fn leased_put_rejects_over_key_limit_without_partial_apply() {
        let mut store = InProcessKvStore::new();
        let lease_id = LeaseId(50);
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id,
                ttl_ticks: 10,
            })
            .expect("lease grant");
        put_test_lease_keys(&mut store, "/lease/full/", MAX_KEYS_PER_LEASE, lease_id);
        let revision_before = store.revision();

        let error = store
            .put(
                format!("/lease/full/{:05}", MAX_KEYS_PER_LEASE),
                b"too-many".to_vec(),
                Some(lease_id),
            )
            .expect_err("lease key limit");

        assert_eq!(
            error,
            KvError::LeaseKeyLimit {
                lease_id,
                observed_keys: MAX_KEYS_PER_LEASE + 1,
                max_keys: MAX_KEYS_PER_LEASE,
            }
        );
        assert_eq!(store.revision(), revision_before);
        assert!(
            store
                .get(&format!("/lease/full/{:05}", MAX_KEYS_PER_LEASE))
                .is_none()
        );

        store
            .put("/lease/full/00000", b"updated".to_vec(), Some(lease_id))
            .expect("update existing leased key at limit");
        assert_eq!(
            store.get("/lease/full/00000").expect("updated").value,
            b"updated"
        );
    }

    #[test]
    fn txn_rejects_leased_put_over_key_limit_without_partial_apply() {
        let mut store = InProcessKvStore::new();
        let lease_id = LeaseId(51);
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id,
                ttl_ticks: 10,
            })
            .expect("lease grant");
        put_test_lease_keys(&mut store, "/lease/txn-full/", MAX_KEYS_PER_LEASE, lease_id);
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        let revision_before = store.revision();

        let error = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    },
                    KvOp::Put {
                        key: format!("/lease/txn-full/{:05}", MAX_KEYS_PER_LEASE),
                        value: b"too-many".to_vec(),
                        lease_id: Some(lease_id),
                    },
                ],
                failure: Vec::new(),
            })
            .expect_err("lease key limit aborts txn");

        assert_eq!(
            error,
            KvError::LeaseKeyLimit {
                lease_id,
                observed_keys: MAX_KEYS_PER_LEASE + 1,
                max_keys: MAX_KEYS_PER_LEASE,
            }
        );
        assert_eq!(store.revision(), revision_before);
        assert_eq!(
            store.get("/config/a").expect("existing value").value,
            b"old"
        );
        assert!(
            store
                .get(&format!("/lease/txn-full/{:05}", MAX_KEYS_PER_LEASE))
                .is_none()
        );
    }

    #[test]
    fn txn_lease_key_limit_accounts_for_prior_branch_delete() {
        let mut store = InProcessKvStore::new();
        let lease_id = LeaseId(52);
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id,
                ttl_ticks: 10,
            })
            .expect("lease grant");
        put_test_lease_keys(&mut store, "/lease/rotate/", MAX_KEYS_PER_LEASE, lease_id);
        let revision_before = store.revision();

        let response = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Delete {
                        key: "/lease/rotate/00000".to_string(),
                    },
                    KvOp::Put {
                        key: format!("/lease/rotate/{:05}", MAX_KEYS_PER_LEASE),
                        value: b"replacement".to_vec(),
                        lease_id: Some(lease_id),
                    },
                ],
                failure: Vec::new(),
            })
            .expect("delete frees lease capacity");

        assert!(response.succeeded);
        assert_eq!(
            store.revision(),
            KvRevision(revision_before.0.saturating_add(2))
        );
        assert!(store.get("/lease/rotate/00000").is_none());
        assert!(
            store
                .get(&format!("/lease/rotate/{:05}", MAX_KEYS_PER_LEASE))
                .is_some()
        );
        assert_eq!(
            store.lease_keys.get(&lease_id).expect("lease keys").len(),
            MAX_KEYS_PER_LEASE
        );
    }

    #[test]
    fn lease_revoke_rejects_over_mutation_budget_without_partial_apply() {
        let lease_id = LeaseId(42);
        let entries = (0..=MAX_KV_MUTATION_EVENTS_PER_COMMAND)
            .map(|index| KvEntry {
                key: format!("/leased/huge/{index:05}"),
                value: vec![index as u8],
                create_revision: KvRevision((index + 1) as u64),
                modify_revision: KvRevision((index + 1) as u64),
                version: KvVersion(1),
                lease_id: Some(lease_id),
            })
            .collect::<Vec<_>>();
        let mut store = InProcessKvStore::restore(KvSnapshot {
            revision: KvRevision(entries.len() as u64),
            compacted_revision: KvRevision::ZERO,
            entries,
            leases: vec![KvLease {
                lease_id,
                ttl_ticks: 10,
                remaining_ticks: 10,
                granted_at: OffsetDateTime::now_utc(),
            }],
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        })
        .expect("restore");
        let revision_before = store.revision();

        let error = store
            .apply_op(KvOp::LeaseRevoke { lease_id })
            .expect_err("lease revoke limit");

        assert_eq!(
            error,
            KvError::MutationEventLimit {
                observed_events: MAX_KV_MUTATION_EVENTS_PER_COMMAND + 1,
                max_events: MAX_KV_MUTATION_EVENTS_PER_COMMAND,
            }
        );
        assert_eq!(store.revision(), revision_before);
        assert!(store.leases.contains_key(&lease_id));
        assert!(store.get("/leased/huge/00000").is_some());
        assert!(
            store
                .get(&format!(
                    "/leased/huge/{:05}",
                    MAX_KV_MUTATION_EVENTS_PER_COMMAND
                ))
                .is_some()
        );
    }

    #[test]
    fn txn_rejects_lease_revoke_over_mutation_budget_without_partial_apply() {
        let mut store = InProcessKvStore::new();
        let lease_id = LeaseId(43);
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id,
                ttl_ticks: 10,
            })
            .expect("lease grant");
        put_test_lease_keys(
            &mut store,
            "/leased/budget/",
            MAX_KV_MUTATION_EVENTS_PER_COMMAND,
            lease_id,
        );
        store
            .put("/config/a", b"old".to_vec(), None)
            .expect("initial put");
        let revision_before = store.revision();

        let error = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![
                    KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"new".to_vec(),
                        lease_id: None,
                    },
                    KvOp::LeaseRevoke { lease_id },
                ],
                failure: Vec::new(),
            })
            .expect_err("mutation budget aborts txn");

        assert_eq!(
            error,
            KvError::MutationEventLimit {
                observed_events: MAX_KV_MUTATION_EVENTS_PER_COMMAND + 1,
                max_events: MAX_KV_MUTATION_EVENTS_PER_COMMAND,
            }
        );
        assert_eq!(store.revision(), revision_before);
        assert_eq!(
            store.get("/config/a").expect("existing value").value,
            b"old"
        );
        assert!(store.leases.contains_key(&lease_id));
        assert!(store.get("/leased/budget/00000").is_some());
    }

    #[test]
    fn watch_prefix_receives_backlog_and_future_events() {
        let mut store = InProcessKvStore::new();
        store
            .put("/services/a", b"one".to_vec(), None)
            .expect("put");
        store.put("/other/a", b"skip".to_vec(), None).expect("put");
        let watch_id = store
            .watch_prefix("/services/", KvRevision(1))
            .expect("watch");

        let backlog = store.drain_watch(watch_id).expect("backlog");
        assert_eq!(backlog.len(), 1);
        assert_eq!(backlog[0].key, "/services/a");

        store
            .put("/services/b", b"two".to_vec(), None)
            .expect("put");
        let future = store.drain_watch(watch_id).expect("future");
        assert_eq!(future.len(), 1);
        assert_eq!(future[0].key, "/services/b");
    }

    #[test]
    fn watch_prefix_index_routes_only_matching_prefixes() {
        let mut store = InProcessKvStore::new();
        let root = store.watch_prefix("", KvRevision(1)).expect("root watch");
        let services = store
            .watch_prefix("/services/", KvRevision(1))
            .expect("services watch");
        let exact = store
            .watch_prefix("/services/a", KvRevision(1))
            .expect("exact watch");
        let other = store
            .watch_prefix("/other/", KvRevision(1))
            .expect("other watch");

        assert_eq!(
            store.matching_watch_ids_for_event_key_for_test("/services/a"),
            vec![root, services, exact],
            "event routing should enumerate only watches whose prefixes match the changed key"
        );

        store
            .put("/services/a", b"one".to_vec(), None)
            .expect("put services");
        assert_eq!(store.drain_watch(root).expect("root events").len(), 1);
        assert_eq!(
            store.drain_watch(services).expect("services events").len(),
            1
        );
        assert_eq!(store.drain_watch(exact).expect("exact events").len(), 1);
        assert!(
            store.drain_watch(other).expect("other events").is_empty(),
            "unmatched watches should not receive the event"
        );

        assert_eq!(store.cancel_watch(services), Ok(true));
        assert_eq!(
            store.matching_watch_ids_for_event_key_for_test("/services/b"),
            vec![root],
            "canceled watches must be removed from the prefix index"
        );

        store
            .put("/services/b", b"two".to_vec(), None)
            .expect("put after cancel");
        assert_eq!(store.drain_watch(root).expect("root second").len(), 1);
        assert!(
            store.drain_watch(exact).expect("exact second").is_empty(),
            "exact key watch should not match a sibling key"
        );
        assert_eq!(
            store.drain_watch(services),
            Err(KvError::UnknownWatch { watch_id: services })
        );
    }

    #[test]
    fn matching_watch_queues_receive_equivalent_event_payloads() {
        let mut store = InProcessKvStore::new();
        let first = store
            .watch_prefix("/services/", KvRevision(1))
            .expect("first watch");
        let second = store
            .watch_prefix("/services/", KvRevision(1))
            .expect("second watch");
        let value = vec![7_u8; 128 * 1024];

        store
            .put("/services/shared", value.clone(), None)
            .expect("put shared event");

        {
            let first_event = store
                .watches
                .get(&first)
                .expect("first watch state")
                .pending
                .front()
                .expect("first pending event");
            let second_event = store
                .watches
                .get(&second)
                .expect("second watch state")
                .pending
                .front()
                .expect("second pending event");
            let history_event = store.events.last().expect("history event");

            assert_eq!(first_event, second_event);
            assert_eq!(first_event, history_event);
        }

        let drained = store.drain_watch(first).expect("drain first watch");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].key, "/services/shared");
        assert_eq!(drained[0].kind, KvEventKind::Put { value });
    }

    #[test]
    fn slow_watch_queue_is_bounded_and_reports_compaction() {
        let mut store = InProcessKvStore::new();
        let watch_id = store
            .watch_prefix("/events/", KvRevision(1))
            .expect("watch");

        for index in 0..=MAX_PENDING_EVENTS_PER_WATCH {
            store
                .put(
                    format!("/events/{index}"),
                    index.to_string().into_bytes(),
                    None,
                )
                .expect("put event");
        }

        let error = store
            .drain_watch(watch_id)
            .expect_err("lagged watch must fail instead of silently dropping events");
        assert_eq!(
            error,
            KvError::Compacted {
                requested: KvRevision(1),
                compacted: KvRevision(1),
            }
        );
        assert_eq!(
            store.drain_watch(watch_id),
            Err(KvError::UnknownWatch { watch_id })
        );
        assert!(
            store
                .matching_watch_ids_for_event_key_for_test("/events/next")
                .is_empty(),
            "lagged watches removed after compaction must leave the prefix index"
        );
    }

    #[test]
    fn cancelled_watch_releases_registration() {
        let mut store = InProcessKvStore::new();
        let watch_id = store
            .watch_prefix("/services/", KvRevision(1))
            .expect("watch");
        store
            .put("/services/a", b"one".to_vec(), None)
            .expect("put");

        assert_eq!(store.cancel_watch(watch_id), Ok(true));
        assert_eq!(store.cancel_watch(watch_id), Ok(false));
        assert_eq!(
            store.drain_watch(watch_id),
            Err(KvError::UnknownWatch { watch_id })
        );
        assert!(
            store
                .matching_watch_ids_for_event_key_for_test("/services/b")
                .is_empty(),
            "canceled watches must leave the prefix index"
        );
        store
            .put("/services/b", b"two".to_vec(), None)
            .expect("put after cancel");
    }

    #[test]
    fn active_watch_count_is_bounded_and_cancel_frees_slot() {
        let mut store = InProcessKvStore::new();
        let mut watch_ids = Vec::new();
        for index in 0..MAX_ACTIVE_WATCHES {
            watch_ids.push(
                store
                    .watch_prefix(format!("/watch/{index}/"), KvRevision(1))
                    .expect("watch within limit"),
            );
        }

        assert_eq!(
            store.watch_prefix("/watch/overflow/", KvRevision(1)),
            Err(KvError::WatchLimit {
                max: MAX_ACTIVE_WATCHES,
            })
        );
        assert_eq!(store.cancel_watch(watch_ids[0]), Ok(true));

        let replacement = store
            .watch_prefix("/watch/replacement/", KvRevision(1))
            .expect("watch after cancel");
        assert_eq!(replacement, WatchId(MAX_ACTIVE_WATCHES as u64 + 1));
    }

    #[test]
    fn event_history_is_bounded_and_advances_compacted_revision() {
        let mut store = InProcessKvStore::new();
        for index in 0..(MAX_RETAINED_EVENTS + 10) {
            store
                .put(
                    format!("/events/{index}"),
                    index.to_string().into_bytes(),
                    None,
                )
                .expect("put event");
        }

        let snapshot = store.snapshot().expect("snapshot");
        assert_eq!(snapshot.events.len(), MAX_RETAINED_EVENTS);
        assert_eq!(snapshot.compacted_revision, KvRevision(10));
        assert_eq!(
            snapshot.events.first().expect("first retained").revision,
            KvRevision(11)
        );
        assert!(matches!(
            store.watch_prefix("/events/", KvRevision(10)),
            Err(KvError::Compacted { .. })
        ));
        assert!(store.watch_prefix("/events/", KvRevision(11)).is_ok());
    }

    #[test]
    fn lease_expiration_deletes_attached_keys() {
        let mut store = InProcessKvStore::new();
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(1),
                ttl_ticks: 2,
            })
            .expect("lease");
        store
            .put("/services/live", b"yes".to_vec(), Some(LeaseId(1)))
            .expect("put leased");

        assert!(store.get("/services/live").is_some());
        assert_eq!(store.tick_leases(1).expect("tick"), Vec::<LeaseId>::new());
        assert!(store.get("/services/live").is_some());
        assert_eq!(store.tick_leases(1).expect("expire"), vec![LeaseId(1)]);
        assert!(store.get("/services/live").is_none());
    }

    #[test]
    fn lease_deadline_index_preserves_snapshot_remaining_ticks_and_keepalive() {
        let mut store = InProcessKvStore::new();
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(1),
                ttl_ticks: 10,
            })
            .expect("long lease");
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(2),
                ttl_ticks: 2,
            })
            .expect("short lease");
        store
            .put("/lease/short", b"short".to_vec(), Some(LeaseId(2)))
            .expect("leased short");

        assert_eq!(
            store.tick_leases(2).expect("expire short"),
            vec![LeaseId(2)]
        );
        assert!(store.get("/lease/short").is_none());
        let remaining = store
            .snapshot()
            .expect("snapshot")
            .leases
            .into_iter()
            .find(|lease| lease.lease_id == LeaseId(1))
            .expect("long lease")
            .remaining_ticks;
        assert_eq!(
            remaining, 8,
            "snapshot materialization should expose aged remaining ticks without scanning all leases"
        );
        assert!(
            store
                .op_response_if_no_effect(&KvOp::LeaseKeepAlive {
                    lease_id: LeaseId(1)
                })
                .expect("keepalive no-effect check")
                .is_none(),
            "aged leases still need a real keepalive"
        );

        store
            .apply_op(KvOp::LeaseKeepAlive {
                lease_id: LeaseId(1),
            })
            .expect("keepalive");
        let refreshed = store
            .snapshot()
            .expect("snapshot")
            .leases
            .into_iter()
            .find(|lease| lease.lease_id == LeaseId(1))
            .expect("refreshed lease")
            .remaining_ticks;
        assert_eq!(refreshed, 10);
    }

    #[test]
    fn lease_deadline_index_is_restored_from_snapshot_remaining_ticks() {
        let mut store = InProcessKvStore::new();
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(7),
                ttl_ticks: 5,
            })
            .expect("lease");
        store
            .put(
                "/lease/restored-deadline",
                b"value".to_vec(),
                Some(LeaseId(7)),
            )
            .expect("leased value");
        assert_eq!(
            store.tick_leases(2).expect("age lease"),
            Vec::<LeaseId>::new()
        );

        let mut restored =
            InProcessKvStore::restore(store.snapshot().expect("snapshot")).expect("restore");
        assert_eq!(
            restored.tick_leases(2).expect("not expired yet"),
            Vec::<LeaseId>::new()
        );
        assert!(restored.get("/lease/restored-deadline").is_some());
        assert_eq!(restored.tick_leases(1).expect("expire"), vec![LeaseId(7)]);
        assert!(restored.get("/lease/restored-deadline").is_none());
    }

    #[test]
    fn tick_leases_spreads_large_expiration_batches_across_calls() {
        let mut store = InProcessKvStore::new();
        for lease_id in [LeaseId(1), LeaseId(2)] {
            store
                .apply_op(KvOp::LeaseGrant {
                    lease_id,
                    ttl_ticks: 1,
                })
                .expect("lease grant");
        }
        put_test_lease_keys(&mut store, "/lease/one/", 3000, LeaseId(1));
        put_test_lease_keys(&mut store, "/lease/two/", 3000, LeaseId(2));
        let revision_before = store.revision();

        assert_eq!(
            store.tick_leases(1).expect("first expiry"),
            vec![LeaseId(1)]
        );
        assert!(!store.leases.contains_key(&LeaseId(1)));
        assert!(store.leases.contains_key(&LeaseId(2)));
        assert!(store.get("/lease/one/00000").is_none());
        assert!(store.get("/lease/two/00000").is_none());
        assert!(store.get("/lease/two/01095").is_none());
        assert!(store.get("/lease/two/01096").is_some());
        assert_eq!(
            store.revision(),
            KvRevision(revision_before.0 + MAX_KV_MUTATION_EVENTS_PER_COMMAND as u64)
        );

        assert_eq!(
            store.tick_leases(0).expect("second expiry"),
            vec![LeaseId(2)]
        );
        assert!(!store.leases.contains_key(&LeaseId(2)));
        assert!(
            store
                .range_prefix("/lease/")
                .expect("range prefix")
                .is_empty()
        );
        assert_eq!(store.revision(), KvRevision(revision_before.0 + 6000));
    }

    #[test]
    fn tick_leases_partially_drains_restored_oversized_lease() {
        let lease_id = LeaseId(9);
        let entries = (0..=MAX_KV_MUTATION_EVENTS_PER_COMMAND)
            .map(|index| KvEntry {
                key: format!("/lease/restored/{index:05}"),
                value: vec![index as u8],
                create_revision: KvRevision((index + 1) as u64),
                modify_revision: KvRevision((index + 1) as u64),
                version: KvVersion(1),
                lease_id: Some(lease_id),
            })
            .collect::<Vec<_>>();
        let mut store = InProcessKvStore::restore(KvSnapshot {
            revision: KvRevision(entries.len() as u64),
            compacted_revision: KvRevision::ZERO,
            entries,
            leases: vec![KvLease {
                lease_id,
                ttl_ticks: 1,
                remaining_ticks: 1,
                granted_at: OffsetDateTime::now_utc(),
            }],
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        })
        .expect("restore");
        let revision_before = store.revision();

        assert_eq!(
            store.tick_leases(1).expect("partial expiry"),
            Vec::<LeaseId>::new()
        );
        assert!(store.leases.contains_key(&lease_id));
        assert_eq!(
            store
                .lease_keys
                .get(&lease_id)
                .expect("remaining restored lease keys")
                .len(),
            1
        );
        assert_eq!(
            store.revision(),
            KvRevision(revision_before.0 + MAX_KV_MUTATION_EVENTS_PER_COMMAND as u64)
        );

        assert_eq!(store.tick_leases(0).expect("finish expiry"), vec![lease_id]);
        assert!(!store.leases.contains_key(&lease_id));
        assert!(
            store
                .range_prefix("/lease/restored/")
                .expect("range prefix")
                .is_empty()
        );
        assert_eq!(
            store.revision(),
            KvRevision(revision_before.0 + MAX_KV_MUTATION_EVENTS_PER_COMMAND as u64 + 1)
        );
    }

    #[test]
    fn lease_revoke_uses_index_and_tracks_reassignment() {
        let mut store = InProcessKvStore::new();
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(1),
                ttl_ticks: 10,
            })
            .expect("lease one");
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(2),
                ttl_ticks: 10,
            })
            .expect("lease two");
        store
            .put("/lease/a", b"a".to_vec(), Some(LeaseId(1)))
            .expect("leased a");
        store
            .put("/lease/b", b"b".to_vec(), Some(LeaseId(1)))
            .expect("leased b");
        store
            .put("/lease/a", b"moved".to_vec(), Some(LeaseId(2)))
            .expect("move a to lease two");
        store
            .put("/lease/free", b"free".to_vec(), None)
            .expect("free");

        assert_eq!(
            store
                .lease_keys
                .get(&LeaseId(1))
                .expect("lease one keys")
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            vec!["/lease/b".to_string()]
        );
        assert!(
            store
                .lease_keys
                .get(&LeaseId(2))
                .expect("lease two keys")
                .iter()
                .any(|key| key == "/lease/a")
        );

        let response = store
            .apply_op(KvOp::LeaseRevoke {
                lease_id: LeaseId(1),
            })
            .expect("revoke lease one");
        assert_eq!(
            response,
            KvOpResponse::LeaseRevoke {
                lease_id: LeaseId(1),
                deleted_count: 1,
            }
        );
        assert!(store.get("/lease/b").is_none());
        assert!(store.get("/lease/a").is_some());
        assert!(store.get("/lease/free").is_some());
        assert!(!store.lease_keys.contains_key(&LeaseId(1)));
    }

    #[test]
    fn lease_index_is_restored_from_snapshot() {
        let mut store = InProcessKvStore::new();
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(7),
                ttl_ticks: 10,
            })
            .expect("lease");
        store
            .put("/lease/restored", b"value".to_vec(), Some(LeaseId(7)))
            .expect("leased value");

        let mut restored =
            InProcessKvStore::restore(store.snapshot().expect("snapshot")).expect("restore");
        assert!(
            restored
                .lease_keys
                .get(&LeaseId(7))
                .expect("restored lease keys")
                .iter()
                .any(|key| key == "/lease/restored")
        );

        restored
            .apply_op(KvOp::LeaseRevoke {
                lease_id: LeaseId(7),
            })
            .expect("revoke restored lease");
        assert!(restored.get("/lease/restored").is_none());
    }

    #[test]
    fn active_lease_count_is_bounded_and_existing_grants_can_refresh() {
        let mut store = InProcessKvStore::new();
        for index in 1..=MAX_ACTIVE_LEASES {
            store
                .apply_op(KvOp::LeaseGrant {
                    lease_id: LeaseId(index as u64),
                    ttl_ticks: 10,
                })
                .expect("lease within limit");
        }

        assert_eq!(
            store.apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(MAX_ACTIVE_LEASES as u64 + 1),
                ttl_ticks: 10,
            }),
            Err(KvError::LeaseLimit {
                max: MAX_ACTIVE_LEASES,
            })
        );
        assert!(
            store
                .apply_op(KvOp::LeaseGrant {
                    lease_id: LeaseId(1),
                    ttl_ticks: 20,
                })
                .is_ok(),
            "refreshing an existing lease id should not consume another active slot"
        );
    }

    #[test]
    fn snapshot_restore_preserves_entries_and_revisions() {
        let mut store = InProcessKvStore::new();
        store
            .put("/dfs/workspaces/w1", b"meta".to_vec(), None)
            .expect("put");
        let snapshot = store.snapshot().expect("snapshot");

        let restored = InProcessKvStore::restore(snapshot).expect("restore");

        assert_eq!(restored.revision(), KvRevision(1));
        assert_eq!(
            restored.get("/dfs/workspaces/w1").expect("entry").value,
            b"meta"
        );
    }

    #[test]
    fn materialized_cache_round_trips_snapshot_as_store() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-materialized-cache");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        let mut store = InProcessKvStore::new();
        store
            .put("alpha", b"one".to_vec(), None)
            .expect("seed cache");

        assert!(!cache.exists());
        assert!(
            cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("write cache")
        );
        assert!(cache.exists());
        assert!(
            !cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("skip unchanged cache")
        );
        let restored = cache.read_store().expect("read cache");
        assert_eq!(restored.get("alpha").expect("alpha").value, b"one");
    }

    #[test]
    fn materialized_cache_locked_compare_reuses_full_identity_cache() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        let root = temp_raft_root("sinomo-kv-locked-materialized-cache-hit");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let cache = paths.local_cache();
        let mut store = InProcessKvStore::new();
        store
            .put("/cached", b"value".to_vec(), None)
            .expect("seed cache");
        let snapshot = store.try_snapshot().expect("snapshot");
        cache
            .write_snapshot(&snapshot)
            .expect("write materialized snapshot");
        let cached = cache.cached_snapshot_arc().expect("read cached arc");
        let strong_count_before = Arc::strong_count(&cached);

        let compared = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        install_materialized_cache_raft_write_pause_for_test(
            paths.snapshot.clone(),
            compared.clone(),
            resume.clone(),
        );
        let writer_cache = cache.clone();
        let writer_snapshot = snapshot.clone();
        let writer = std::thread::spawn(move || {
            writer_cache.write_raft_snapshot_if_changed(&writer_snapshot)
        });
        compared.wait();
        let strong_count_during_locked_compare = Arc::strong_count(&cached);
        resume.wait();
        let result = writer.join().expect("join cached writer");
        clear_materialized_cache_raft_write_pause_for_test(&paths.snapshot);

        assert!(!result.expect("skip durable-equivalent snapshot"));
        assert!(
            strong_count_during_locked_compare > strong_count_before,
            "the locked comparison should retain the identity-validated cached Arc instead of decoding another snapshot"
        );
    }

    #[test]
    fn materialized_cache_initial_write_skips_required_snapshot_read() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-materialized-cache-initial-write");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        let mut store = InProcessKvStore::new();
        store
            .put("alpha", b"one".to_vec(), None)
            .expect("seed cache");

        reset_required_object_file_reads_for_test(cache.path());
        assert!(
            cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("initial write")
        );
        assert_eq!(
            required_object_file_read_count_for_test(cache.path()),
            0,
            "initial materialized-cache writes should use the optional snapshot read path, not a required missing-file read"
        );
    }

    #[test]
    fn materialized_cache_optional_snapshot_read_handles_absent_present_and_invalid() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-materialized-optional");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        assert!(
            cache
                .read_snapshot_arc_if_present()
                .expect("absent optional snapshot")
                .is_none()
        );

        let mut store = InProcessKvStore::new();
        store
            .put("alpha", b"one".to_vec(), None)
            .expect("seed cache");
        cache
            .write_snapshot(&store.snapshot().expect("snapshot"))
            .expect("write materialized snapshot");
        let snapshot = cache
            .read_snapshot_arc_if_present()
            .expect("present optional snapshot")
            .expect("snapshot");
        assert_eq!(snapshot.get("alpha").expect("alpha").value, b"one");

        std::fs::remove_file(cache.path()).expect("remove snapshot");
        std::fs::create_dir(cache.path()).expect("replace snapshot with directory");
        let error = cache
            .read_snapshot_arc_if_present()
            .expect_err("directory is not absence");
        assert!(
            error.to_string().contains("kv-cache.sobj"),
            "present invalid snapshots should stay errors, got {error}"
        );
    }

    #[test]
    fn materialized_cache_canonicalizes_external_snapshot_entries_on_read() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-materialized-canonical-read");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        let entry = |key: &str, value: &[u8]| KvEntry {
            key: key.to_string(),
            value: value.to_vec(),
            create_revision: KvRevision(1),
            modify_revision: KvRevision(1),
            version: KvVersion(1),
            lease_id: None,
        };
        let snapshot = KvSnapshot {
            revision: KvRevision(2),
            compacted_revision: KvRevision::ZERO,
            entries: vec![
                entry("beta", b"two"),
                entry("alpha", b"stale"),
                entry("alpha", b"one"),
            ],
            leases: vec![
                KvLease {
                    lease_id: LeaseId(7),
                    ttl_ticks: 10,
                    remaining_ticks: 10,
                    granted_at: OffsetDateTime::UNIX_EPOCH,
                },
                KvLease {
                    lease_id: LeaseId(7),
                    ttl_ticks: 20,
                    remaining_ticks: 20,
                    granted_at: OffsetDateTime::UNIX_EPOCH,
                },
            ],
            events: Vec::new(),
            committed_requests: Vec::new(),
            expired_requests: Vec::new(),
        };
        write_object_file(cache.path(), &snapshot).expect("write external snapshot");

        let read = cache.read_snapshot().expect("read canonical snapshot");
        assert_eq!(
            read.entries
                .iter()
                .map(|entry| entry.key.as_str())
                .collect::<Vec<_>>(),
            vec!["alpha", "beta"]
        );
        assert_eq!(read.get("alpha").expect("alpha").value, b"one");
        assert_eq!(read.leases.len(), 1);
        assert_eq!(read.leases[0].ttl_ticks, 20);
    }

    #[test]
    fn materialized_cache_skips_rewrite_on_revision_only_changes() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-durable-skip");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        let mut store = InProcessKvStore::new();
        store.put("alpha", b"one".to_vec(), None).expect("seed");
        assert!(
            cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("initial write")
        );

        // Re-put the identical value: modify_revision/version advance and an event is
        // appended, but the durable key/value state is unchanged -> no rewrite.
        store.put("alpha", b"one".to_vec(), None).expect("re-put");
        let snap = store.snapshot().expect("snapshot");
        assert!(snap.revision.0 > 1, "revision should have advanced");
        assert!(
            !cache
                .write_snapshot_if_changed(&snap)
                .expect("durable-equal skip"),
            "re-putting an identical value must not rewrite the snapshot"
        );

        // A real value change still rewrites.
        store.put("alpha", b"two".to_vec(), None).expect("change");
        assert!(
            cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("changed write"),
            "a real value change must rewrite the snapshot"
        );
        assert_eq!(
            cache
                .read_store()
                .expect("read")
                .get("alpha")
                .expect("a")
                .value,
            b"two"
        );
    }

    #[test]
    fn materialized_cache_raft_view_read_skips_extra_durable_state_stats() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        let root = temp_raft_root("sinomo-kv-raft-view-single-identity-probe");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        let wal_paths = KvWalPaths::new(root.join("raft"));
        let node_id =
            NodeId::from_legacy_named("node_raft_view_single_identity_probe").expect("node id");

        {
            let mut node = DurableRaftKvNode::open_with_materialized_cache(
                node_id.clone(),
                wal_paths.clone(),
                &cache,
            )
            .expect("open durable node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/raft-view/single-probe".to_string(),
                        value: b"value".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append command");
            node.commit_to(entry.index).expect("commit command");
        }

        reset_durable_state_path_exists_probes_for_test(&wal_paths);
        let snapshot = cache
            .read_snapshot_with_raft_view(node_id, wal_paths.clone())
            .expect("read raft view");
        assert_eq!(
            snapshot
                .get("/raft-view/single-probe")
                .expect("committed value")
                .value,
            b"value"
        );
        assert_eq!(
            durable_state_path_exists_probe_count_for_test(&wal_paths),
            0,
            "raft-view reads should derive durable-state presence from the identity probe"
        );
    }

    #[test]
    fn materialized_cache_persists_lease_decay() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-lease-decay");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        let mut store = InProcessKvStore::new();
        store
            .apply_op(KvOp::LeaseGrant {
                lease_id: LeaseId(1),
                ttl_ticks: 10,
            })
            .expect("lease");
        store
            .put("/lease/live", b"yes".to_vec(), Some(LeaseId(1)))
            .expect("put leased");
        assert!(
            cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("initial write")
        );

        store.tick_leases(4).expect("age lease");
        assert_eq!(
            store
                .snapshot()
                .expect("snapshot")
                .leases
                .iter()
                .find(|lease| lease.lease_id == LeaseId(1))
                .expect("aged lease")
                .remaining_ticks,
            6
        );
        assert!(
            cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("lease decay write"),
            "lease countdown state is restart-visible and must be persisted"
        );

        let restored = cache.read_store().expect("read");
        assert_eq!(
            restored
                .snapshot()
                .expect("snapshot")
                .leases
                .iter()
                .find(|lease| lease.lease_id == LeaseId(1))
                .expect("restored lease")
                .remaining_ticks,
            6
        );
    }

    #[test]
    fn materialized_cache_reports_exact_materialized_snapshot_changes() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-materialized-exact-change");
        let cache = KvMaterializedCache::new(root.join("kv-cache.sobj"));
        let mut store = InProcessKvStore::new();
        store.put("alpha", b"one".to_vec(), None).expect("seed");
        let initial = store.snapshot().expect("snapshot");

        assert!(
            cache
                .write_snapshot_if_materialized_changed(&initial)
                .expect("initial write")
        );
        assert!(
            !cache
                .write_snapshot_if_materialized_changed(&initial)
                .expect("skip exact match"),
            "identical materialized snapshots should be skipped"
        );

        store.put("alpha", b"one".to_vec(), None).expect("re-put");
        let event_only_change = store.snapshot().expect("snapshot");
        assert!(
            kv_snapshot_durable_eq(&initial, &event_only_change),
            "test setup should differ only in revision/event metadata"
        );
        assert!(
            cache
                .write_snapshot_if_materialized_changed(&event_only_change)
                .expect("event-only materialized write"),
            "revision/event changes must be reported when callers publish snapshot-backed events"
        );

        let persisted = cache.read_snapshot().expect("read exact snapshot");
        assert_eq!(persisted.revision, event_only_change.revision);
        assert_eq!(persisted.events, event_only_change.events);
    }

    #[test]
    fn materialized_cache_compacts_event_history_to_configured_limit() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-materialized-compact");
        let cache =
            KvMaterializedCache::new(root.join("kv-cache.sobj")).with_max_materialized_events(4);
        let mut store = InProcessKvStore::new();
        for index in 0..20 {
            store
                .put(format!("k{index}"), vec![index as u8], None)
                .expect("seed");
        }
        assert!(store.snapshot().expect("snapshot").events.len() > 4);
        assert!(
            cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("write cache")
        );
        let persisted = cache.read_snapshot().expect("read cache");
        assert!(
            persisted.events.len() <= 4,
            "persisted event history should be compacted to the limit, got {}",
            persisted.events.len()
        );
        // Entries are preserved even though the event tail is trimmed.
        assert_eq!(persisted.entries.len(), 20);
        // Re-writing the same store is a no-op (compaction is deterministic).
        assert!(
            !cache
                .write_snapshot_if_changed(&store.snapshot().expect("snapshot"))
                .expect("skip unchanged")
        );
    }

    #[test]
    fn materialized_cache_does_not_replace_existing_raft_log() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-cache-does-not-replace-log");
        let node_id = NodeId::from_legacy_named("node_cache_existing_log").expect("node");
        let wal_paths = KvWalPaths::new(root.join("raft"));
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("open raft node");
            node.append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/raft-log".to_string(),
                    value: b"raft".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append uncommitted");
        }

        let cache = KvMaterializedCache::new(root.join("cache.sobj"));
        let mut cache_store = InProcessKvStore::new();
        cache_store
            .put("/cache", b"cache".to_vec(), None)
            .expect("seed cache");
        cache
            .write_snapshot(&cache_store.snapshot().expect("snapshot"))
            .expect("write cache");

        let node = DurableRaftKvNode::open_with_materialized_cache(node_id, wal_paths, &cache)
            .expect("open with cache");
        assert_eq!(node.last_log_index(), 1);
        assert!(node.store().get("/cache").is_none());
    }

    #[test]
    fn unanchored_materialized_snapshot_does_not_inflate_replayed_raft_revision() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-unanchored-cache-replay");
        let leader_id = NodeId::from_legacy_named("node_unanchored_cache_leader").expect("leader");
        let leader_paths = KvWalPaths::new(root.join("leader-raft"));
        let (leader_snapshot, entries, leader_commit) = {
            let mut leader =
                DurableRaftKvNode::open(leader_id.clone(), leader_paths).expect("open leader");
            for (key, value) in [
                ("/replay/a", b"a".as_slice()),
                ("/replay/b", b"b".as_slice()),
            ] {
                let entry = leader
                    .append_local_command(
                        1,
                        KvCommand::Op(KvOp::Put {
                            key: key.to_string(),
                            value: value.to_vec(),
                            lease_id: None,
                        }),
                    )
                    .expect("append leader command");
                leader
                    .commit_to(entry.index)
                    .expect("commit leader command");
            }
            (
                leader.store().try_snapshot().expect("leader snapshot"),
                leader.log().to_vec(),
                leader.applied_index(),
            )
        };
        assert_eq!(leader_snapshot.revision.0, leader_commit);

        let follower_id =
            NodeId::from_legacy_named("node_unanchored_cache_follower").expect("follower");
        let follower_kv = ClusterKvPaths::new(root.join("follower"));
        assert!(
            write_imported_cluster_kv_snapshot_if_changed(&follower_kv, &leader_snapshot, |_| {
                false
            })
            .expect("import leader read model")
        );
        let cache = follower_kv.local_cache();
        let follower_paths = cache.raft_wal_paths(&follower_id);
        assert!(
            !follower_paths.snapshot.exists(),
            "a KvSnapshot without index/term must not create a Raft snapshot"
        );

        let mut follower = cache
            .open_raft_node(follower_id)
            .expect("open empty follower");
        assert_eq!(follower.applied_index(), 0);
        assert_eq!(follower.last_log_index(), 0);
        assert_eq!(follower.store().revision(), KvRevision::ZERO);
        assert!(follower.store().get("/replay/a").is_none());

        let response = follower
            .append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 1,
                leader_id,
                prev_log_index: 0,
                prev_log_term: 0,
                entries,
                leader_commit,
            })
            .expect("replay authoritative log");
        assert!(response.success);
        assert_eq!(follower.applied_index(), leader_commit);
        assert_eq!(
            follower.store().try_snapshot().expect("follower snapshot"),
            leader_snapshot,
            "replaying indices 1..N must reconstruct the imported state once, not apply it on top of itself"
        );
    }

    #[test]
    fn behind_local_raft_publish_preserves_newer_imported_materialized_snapshot() {
        let root = temp_raft_root("sinomo-kv-behind-raft-preserves-imported-cache");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let node_id = NodeId::from_legacy_named("node_behind_raft_preserves_import").expect("node");
        let cache = paths.local_cache();

        let mut imported_store = InProcessKvStore::new();
        imported_store
            .put("/imported/a", b"a".to_vec(), None)
            .expect("seed imported a");
        imported_store
            .put("/imported/b", b"b".to_vec(), None)
            .expect("seed imported b");
        let imported = imported_store.try_snapshot().expect("imported snapshot");
        assert!(
            write_imported_cluster_kv_snapshot_if_changed(&paths, &imported, |_| false)
                .expect("import snapshot")
        );

        let local = paths
            .set_raft_leader_and_write_snapshot_if_changed(&node_id, 1)
            .expect("publish local raft metadata change");
        assert_eq!(local.revision, KvRevision::ZERO);
        assert_eq!(
            cache.cached_snapshot().expect("read materialized cache"),
            imported,
            "a behind local Raft view must not move the imported read model backwards"
        );
        let local_read = cache
            .current_snapshot(node_id.clone())
            .expect("read local raft view");
        assert_eq!(local_read.revision, KvRevision::ZERO);
        assert_eq!(
            cache.cached_snapshot().expect("read materialized cache"),
            imported,
            "refreshing the materialized cache from a behind Raft view must be monotonic"
        );

        let local = paths
            .append_kv_command_and_publish(
                &node_id,
                KvCommand::Op(KvOp::Put {
                    key: "/imported/a".to_string(),
                    value: b"a".to_vec(),
                    lease_id: None,
                }),
                |_| false,
            )
            .expect("publish partially caught-up local raft view");
        assert_eq!(local.revision, KvRevision(1));
        assert_eq!(
            cache.cached_snapshot().expect("read materialized cache"),
            imported,
            "partial Raft replay must retain the newer imported read model"
        );
    }

    #[test]
    fn out_of_order_imported_snapshots_do_not_regress_materialized_revision() {
        let root = temp_raft_root("sinomo-kv-out-of-order-imports");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let cache = paths.local_cache();

        let mut store = InProcessKvStore::new();
        store
            .put("/imported/a", b"a".to_vec(), None)
            .expect("seed older import");
        let older = store.try_snapshot().expect("older snapshot");
        store
            .put("/imported/b", b"b".to_vec(), None)
            .expect("seed newer import");
        let newer = store.try_snapshot().expect("newer snapshot");

        assert!(
            write_imported_cluster_kv_snapshot_if_changed(&paths, &newer, |_| false)
                .expect("write newer import")
        );
        assert!(
            !write_imported_cluster_kv_snapshot_if_changed(&paths, &older, |_| false)
                .expect("reject out-of-order import")
        );
        assert!(
            !write_cluster_kv_snapshot_if_changed(&paths, &older)
                .expect("reject direct out-of-order import")
        );

        let mut equivalent = newer.clone();
        equivalent.events.clear();
        assert_ne!(equivalent, newer);
        assert!(kv_snapshot_durable_eq(&equivalent, &newer));
        assert!(
            !write_imported_cluster_kv_snapshot_if_changed(&paths, &equivalent, |_| false)
                .expect("skip equal-revision durable-equivalent import")
        );

        let mut conflicting_store = InProcessKvStore::new();
        conflicting_store
            .put("/conflicting/a", b"a".to_vec(), None)
            .expect("seed conflicting a");
        conflicting_store
            .put("/conflicting/b", b"b".to_vec(), None)
            .expect("seed conflicting b");
        let conflicting = conflicting_store
            .try_snapshot()
            .expect("conflicting snapshot");
        assert_eq!(conflicting.revision, newer.revision);
        assert_eq!(
            write_cluster_kv_snapshot_if_changed(&paths, &conflicting)
                .expect_err("reject equal-revision direct conflict"),
            KvError::ImportedSnapshotRevisionConflict {
                revision: newer.revision,
            }
        );
        assert_eq!(
            cache.cached_snapshot().expect("read materialized cache"),
            newer,
            "every imported read-model path must retain the highest observed revision"
        );
    }

    #[test]
    fn equal_revision_imports_follow_committed_log_generation() {
        let source_root = temp_raft_root("sinomo-kv-equal-revision-generation-source");
        let source_node_id =
            NodeId::from_legacy_named("node_equal_revision_generation_source").expect("node");
        let source_paths = KvWalPaths::new(source_root.join("raft"));
        let (before_barrier, after_barrier) = {
            let mut node = DurableRaftKvNode::open(source_node_id, source_paths)
                .expect("open source raft node");
            let put = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/generation/value".to_string(),
                        value: b"stable".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append mutating command");
            node.commit_to(put.index).expect("commit mutating command");
            let before_barrier = node
                .store()
                .try_snapshot()
                .expect("snapshot before barrier");

            let barrier = node
                .append_local_command(1, KvCommand::Barrier)
                .expect("append barrier");
            node.commit_to(barrier.index).expect("commit barrier");
            let after_barrier = node.store().try_snapshot().expect("snapshot after barrier");
            (before_barrier, after_barrier)
        };
        assert_eq!(before_barrier.revision, after_barrier.revision);
        assert!(
            kv_snapshot_materialized_generation(&before_barrier)
                < kv_snapshot_materialized_generation(&after_barrier),
            "a committed no-op must advance the materialized generation"
        );
        assert!(!kv_snapshot_durable_eq(&before_barrier, &after_barrier));

        let root = temp_raft_root("sinomo-kv-equal-revision-generation-cache");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        assert!(
            write_imported_cluster_kv_snapshot_if_changed(&paths, &before_barrier, |_| false)
                .expect("write pre-barrier snapshot")
        );
        assert!(
            write_imported_cluster_kv_snapshot_if_changed(&paths, &after_barrier, |_| false)
                .expect("advance equal-revision generation")
        );
        assert!(
            !write_imported_cluster_kv_snapshot_if_changed(&paths, &before_barrier, |_| false)
                .expect("skip older equal-revision generation")
        );
        assert_eq!(
            paths
                .local_cache()
                .cached_snapshot()
                .expect("read latest generation"),
            after_barrier
        );
    }

    #[test]
    fn equal_revision_generation_orders_lease_and_request_expiry_changes() {
        let source_root = temp_raft_root("sinomo-kv-lease-generation-source");
        let source_node_id =
            NodeId::from_legacy_named("node_lease_generation_source").expect("node");
        let source_paths = KvWalPaths::new(source_root.join("raft"));
        let (before_lease, with_lease, mut with_expired_request) = {
            let mut node = DurableRaftKvNode::open(source_node_id, source_paths)
                .expect("open source raft node");
            let barrier = node
                .append_local_command(1, KvCommand::Barrier)
                .expect("append initial barrier");
            node.commit_to(barrier.index)
                .expect("commit initial barrier");
            let before_lease = node.store().try_snapshot().expect("snapshot before lease");

            let lease = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::LeaseGrant {
                        lease_id: LeaseId(9),
                        ttl_ticks: 20,
                    }),
                )
                .expect("append lease grant");
            node.commit_to(lease.index).expect("commit lease grant");
            let with_lease = node.store().try_snapshot().expect("snapshot with lease");

            let barrier = node
                .append_local_command(1, KvCommand::Barrier)
                .expect("append retention barrier");
            node.commit_to(barrier.index)
                .expect("commit retention barrier");
            let with_expired_request = node
                .store()
                .try_snapshot()
                .expect("snapshot before request retention projection");
            (before_lease, with_lease, with_expired_request)
        };

        // Request retention evicts the oldest committed record and appends its
        // id to the tombstone order. The eviction can be triggered by the
        // same no-op commit that advanced this generation.
        let oldest = with_expired_request
            .committed_requests
            .iter()
            .min_by_key(|record| record.log_index)
            .expect("oldest committed request")
            .request_id
            .clone();
        with_expired_request
            .committed_requests
            .retain(|record| record.request_id != oldest);
        with_expired_request.expired_requests.push(oldest);

        assert_eq!(before_lease.revision, with_lease.revision);
        assert_eq!(with_lease.revision, with_expired_request.revision);
        assert!(before_lease.leases.is_empty());
        assert_eq!(with_lease.leases.len(), 1);
        assert!(with_expired_request.expired_requests.len() == 1);
        assert!(
            kv_snapshot_materialized_generation(&before_lease)
                < kv_snapshot_materialized_generation(&with_lease)
        );
        assert!(
            kv_snapshot_materialized_generation(&with_lease)
                < kv_snapshot_materialized_generation(&with_expired_request)
        );

        let root = temp_raft_root("sinomo-kv-lease-generation-cache");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        assert!(
            write_cluster_kv_snapshot_if_changed(&paths, &before_lease)
                .expect("write pre-lease generation")
        );
        assert!(
            write_cluster_kv_snapshot_if_changed(&paths, &with_lease)
                .expect("write lease-only generation")
        );
        assert!(
            write_cluster_kv_snapshot_if_changed(&paths, &with_expired_request)
                .expect("write request-retention generation")
        );
        assert!(
            !write_cluster_kv_snapshot_if_changed(&paths, &with_lease)
                .expect("skip older lease generation")
        );
        assert_eq!(
            paths
                .local_cache()
                .cached_snapshot()
                .expect("read request-retention generation"),
            with_expired_request.canonicalized()
        );
    }

    #[test]
    fn equal_revision_generation_advances_import_past_local_raft_view() {
        let root = temp_raft_root("sinomo-kv-equal-generation-local-raft");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let node_id = NodeId::from_legacy_named("node_equal_generation_local_raft").expect("node");
        let local = paths
            .append_kv_command_and_publish(
                &node_id,
                KvCommand::Op(KvOp::Put {
                    key: "/generation/local".to_string(),
                    value: b"stable".to_vec(),
                    lease_id: None,
                }),
                |_| false,
            )
            .expect("commit local value");
        let mut imported = local.clone();
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let command_digest = request.digest().expect("barrier digest");
        imported.committed_requests.push(KvCommittedRequestRecord {
            request_id: request.request_id,
            command_digest,
            term: 1,
            log_index: kv_snapshot_materialized_generation(&local)
                .1
                .saturating_add(1),
            revision: local.revision,
            txn_response: None,
        });
        imported.canonicalize();

        assert_eq!(local.revision, imported.revision);
        assert!(
            write_imported_cluster_kv_snapshot_if_changed(&paths, &imported, |_| false)
                .expect("import equal-revision newer generation")
        );
        assert!(
            !paths
                .write_raft_snapshot_if_changed(&local)
                .expect("preserve imported generation over local raft view")
        );
        assert_eq!(
            paths
                .local_cache()
                .cached_snapshot()
                .expect("read imported generation"),
            imported
        );
    }

    #[test]
    fn corrupt_materialized_cache_blocks_import_and_routine_raft_publication() {
        let root = temp_raft_root("sinomo-kv-corrupt-materialized-fails-closed");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let node_id =
            NodeId::from_legacy_named("node_corrupt_materialized_fails_closed").expect("node");
        let corrupt = b"corrupt materialized snapshot";
        std::fs::create_dir_all(&paths.root).expect("cluster root");
        std::fs::write(&paths.snapshot, corrupt).expect("write corrupt cache");

        let mut imported_store = InProcessKvStore::new();
        imported_store
            .put("/imported/a", b"a".to_vec(), None)
            .expect("seed import");
        let imported = imported_store.try_snapshot().expect("imported snapshot");
        assert!(matches!(
            write_cluster_kv_snapshot_if_changed(&paths, &imported)
                .expect_err("corrupt cache must reject import"),
            KvError::Serialization { .. }
        ));
        assert_eq!(
            std::fs::read(&paths.snapshot).expect("read cache after rejected import"),
            corrupt
        );

        assert!(matches!(
            paths
                .set_raft_leader_and_write_snapshot_if_changed(&node_id, 1)
                .expect_err("corrupt cache must reject routine Raft publication"),
            KvError::Serialization { .. }
        ));
        assert_eq!(
            std::fs::read(&paths.snapshot).expect("read cache after rejected Raft publication"),
            corrupt
        );
    }

    #[test]
    fn materialized_cache_serializes_import_against_stale_raft_publication() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        let root = temp_raft_root("sinomo-kv-materialized-cache-write-race");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let cache = paths.local_cache();
        let stale = InProcessKvStore::new()
            .try_snapshot()
            .expect("stale raft snapshot");
        let mut imported_store = InProcessKvStore::new();
        imported_store
            .put("/imported/a", b"a".to_vec(), None)
            .expect("seed imported a");
        imported_store
            .put("/imported/b", b"b".to_vec(), None)
            .expect("seed imported b");
        let imported = imported_store.try_snapshot().expect("imported snapshot");

        let compared = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        install_materialized_cache_raft_write_pause_for_test(
            paths.snapshot.clone(),
            compared.clone(),
            resume.clone(),
        );

        let stale_cache = cache.clone();
        let stale_writer =
            std::thread::spawn(move || stale_cache.write_raft_snapshot_if_changed(&stale));
        compared.wait();

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let imported_cache = cache.clone();
        let expected = imported.clone();
        let imported_writer = std::thread::spawn(move || {
            started_tx.send(()).expect("signal imported writer start");
            let result = imported_cache.write_imported_snapshot_if_changed(&expected);
            finished_tx.send(()).expect("signal imported writer finish");
            result
        });
        started_rx.recv().expect("imported writer started");
        let imported_finished_while_stale_paused =
            finished_rx.recv_timeout(Duration::from_millis(100)).is_ok();

        resume.wait();
        let stale_result = stale_writer.join().expect("join stale writer");
        let imported_result = imported_writer.join().expect("join imported writer");
        clear_materialized_cache_raft_write_pause_for_test(&paths.snapshot);

        assert!(stale_result.expect("publish stale raft snapshot"));
        assert!(imported_result.expect("publish imported snapshot"));
        assert!(
            !imported_finished_while_stale_paused,
            "the imported writer must wait for the stale Raft comparison and publication"
        );
        assert_eq!(
            cache.cached_snapshot().expect("read final snapshot"),
            imported,
            "an out-of-order stale Raft publication must not overwrite a newer import"
        );
    }

    #[test]
    fn local_cache_current_snapshot_does_not_initialize_empty_raft_root() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-empty-raft-read-only");
        let node_id = NodeId::from_legacy_named("node_empty_raft_read_only").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        let wal_paths = cache.raft_wal_paths(&node_id);
        std::fs::create_dir_all(&wal_paths.root).expect("empty raft root");

        let mut store = InProcessKvStore::new();
        store
            .put("/cached", b"available".to_vec(), None)
            .expect("seed cache");
        cache
            .write_snapshot(&store.snapshot().expect("snapshot"))
            .expect("write materialized cache");

        let snapshot = cache
            .current_snapshot_arc(node_id)
            .expect("read current snapshot");
        assert_eq!(
            snapshot.get("/cached").expect("cached value").value,
            b"available"
        );
        assert!(!wal_paths.lock.exists(), "read should not create raft lock");
        assert!(
            !wal_paths.hard_state.exists(),
            "read should not create raft hard state"
        );
        assert!(!wal_paths.wal.exists(), "read should not create raft wal");
        assert!(
            !wal_paths.snapshot.exists(),
            "read should not create raft snapshot"
        );
    }

    #[test]
    fn local_cache_empty_snapshot_does_not_initialize_empty_raft_root() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-empty-raft-empty-read-only");
        let node_id = NodeId::from_legacy_named("node_empty_raft_empty_read_only").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        let wal_paths = cache.raft_wal_paths(&node_id);
        std::fs::create_dir_all(&wal_paths.root).expect("empty raft root");

        let snapshot = cache
            .current_snapshot_arc(node_id)
            .expect("read empty current snapshot");
        assert_eq!(snapshot.entries.len(), 0);
        assert!(!wal_paths.lock.exists(), "read should not create raft lock");
        assert!(
            !wal_paths.hard_state.exists(),
            "read should not create raft hard state"
        );
        assert!(!wal_paths.wal.exists(), "read should not create raft wal");
        assert!(
            !wal_paths.snapshot.exists(),
            "read should not create raft snapshot"
        );
    }

    #[test]
    fn materialized_cache_raft_view_reports_invalid_snapshot_without_initializing_empty_raft() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-empty-raft-invalid-cache-read-only");
        let node_id = NodeId::from_legacy_named("node_invalid_cache_read_only").expect("node");
        let cache = KvMaterializedCache::new(root.join("cache.sobj"));
        let wal_paths = KvWalPaths::new(root.join("raft"));
        std::fs::create_dir_all(&wal_paths.root).expect("empty raft root");
        std::fs::create_dir_all(cache.path()).expect("invalid materialized cache path");

        let error = cache
            .read_snapshot_with_raft_view(node_id, wal_paths.clone())
            .expect_err("invalid materialized cache should stay an error");

        assert!(
            error.to_string().contains("cache.sobj"),
            "error should identify the invalid materialized cache path, got {error}"
        );
        assert!(!wal_paths.lock.exists(), "read should not create raft lock");
        assert!(
            !wal_paths.hard_state.exists(),
            "read should not create raft hard state"
        );
        assert!(!wal_paths.wal.exists(), "read should not create raft wal");
        assert!(
            !wal_paths.snapshot.exists(),
            "read should not create raft snapshot"
        );
    }

    #[test]
    fn materialized_cache_open_preserves_corrupt_raft_without_reinitializing() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-corrupt-raft-fails-closed");
        let node_id = NodeId::from_legacy_named("node_corrupt_raft_fails_closed").expect("node");
        let wal_paths = KvWalPaths::new(root.join("raft"));
        std::fs::create_dir_all(&wal_paths.root).expect("raft root");
        let corrupt_bytes = b"corrupt raft snapshot";
        std::fs::write(&wal_paths.snapshot, corrupt_bytes).expect("write corrupt raft snapshot");
        let cache = KvMaterializedCache::new(root.join("cache.sobj"));
        let mut cached_store = InProcessKvStore::new();
        cached_store
            .put("/cached", b"read-only".to_vec(), None)
            .expect("seed materialized cache");
        cache
            .write_snapshot(&cached_store.try_snapshot().expect("cached snapshot"))
            .expect("write materialized cache");

        let error =
            DurableRaftKvNode::open_with_materialized_cache(node_id, wal_paths.clone(), &cache)
                .expect_err("corrupt raft must fail closed");

        assert!(
            error.to_string().contains("snapshot.sobj"),
            "error should identify the corrupt Raft snapshot, got {error}"
        );
        assert_eq!(
            std::fs::read(&wal_paths.snapshot).expect("read preserved corrupt snapshot"),
            corrupt_bytes,
            "opening with a materialized cache must not quarantine or replace corrupt Raft state"
        );
        let quarantine_prefix = format!(
            "{}.corrupt-{}-",
            wal_paths
                .root
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("raft"),
            std::process::id()
        );
        let quarantined = std::fs::read_dir(&root)
            .expect("read root")
            .filter_map(Result::ok)
            .any(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(&quarantine_prefix))
            });
        assert!(
            !quarantined,
            "corrupt Raft state must stay in place for explicit recovery"
        );
        assert_eq!(
            cache
                .read_store()
                .expect("materialized cache remains readable")
                .get("/cached")
                .expect("cached value")
                .value,
            b"read-only"
        );
    }

    #[test]
    fn local_cache_current_store_prefers_raft_and_refreshes_materialized_cache() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-cache");
        let node_id = NodeId::from_legacy_named("node_local_cache").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        {
            let mut node = cache.open_raft_node(node_id.clone()).expect("open raft");
            node.append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/raft-current".to_string(),
                    value: b"current".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append raft value");
            node.commit_to(1).expect("commit raft value");
        }
        let mut stale_store = InProcessKvStore::new();
        stale_store
            .put("/cache-only", b"stale".to_vec(), None)
            .expect("seed stale cache");
        cache
            .write_snapshot(&stale_store.snapshot().expect("snapshot"))
            .expect("write stale cache");

        let current = cache.current_store(node_id).expect("read current store");
        assert!(current.get("/cache-only").is_none());
        assert_eq!(
            current.get("/raft-current").expect("raft value").value,
            b"current"
        );
        let refreshed = cache.cached_store().expect("read refreshed cache");
        assert_eq!(
            refreshed
                .get("/raft-current")
                .expect("cached raft value")
                .value,
            b"current"
        );
    }

    #[test]
    fn local_cache_current_store_falls_back_to_snapshot_when_raft_node_is_busy() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-cache-busy-fallback");
        let node_id = NodeId::from_legacy_named("node_local_cache_busy").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        let mut cached_store = InProcessKvStore::new();
        cached_store
            .put("/cached", b"available".to_vec(), None)
            .expect("seed cache");
        cache
            .write_snapshot(&cached_store.snapshot().expect("snapshot"))
            .expect("write cache");
        let _held_node = cache
            .open_raft_node(node_id.clone())
            .expect("hold raft lock");

        let current = cache
            .current_store(node_id)
            .expect("busy raft should fall back to materialized snapshot");
        assert_eq!(
            current.get("/cached").expect("cached value").value,
            b"available"
        );
    }

    #[test]
    fn local_cache_current_store_uses_raft_view_cache_when_lock_is_busy() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-cache-raft-view-cache");
        let node_id = NodeId::from_legacy_named("node_local_cache_raft_view_cache").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        {
            let mut node = cache.open_raft_node(node_id.clone()).expect("open raft");
            node.append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/raft-cached".to_string(),
                    value: b"current".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append raft value");
            node.commit_to(1).expect("commit raft value");
        }

        let current = cache
            .current_store(node_id.clone())
            .expect("seed raft view cache");
        assert_eq!(
            current.get("/raft-cached").expect("raft value").value,
            b"current"
        );

        let mut stale_store = InProcessKvStore::new();
        stale_store
            .put("/cache-only", b"stale".to_vec(), None)
            .expect("seed stale cache");
        cache
            .write_snapshot(&stale_store.snapshot().expect("snapshot"))
            .expect("write stale materialized cache");
        let _held_node = cache
            .open_raft_node(node_id.clone())
            .expect("hold raft lock");

        let cached = cache
            .current_store(node_id)
            .expect("busy raft should use validated raft view cache");
        assert!(cached.get("/cache-only").is_none());
        assert_eq!(
            cached.get("/raft-cached").expect("cached raft value").value,
            b"current"
        );
    }

    #[test]
    fn local_cache_point_and_prefix_reads_use_cached_raft_view_when_lock_is_busy() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-cache-snapshot-read-cache");
        let node_id = NodeId::from_legacy_named("node_local_cache_snapshot_read").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        {
            let mut node = cache.open_raft_node(node_id.clone()).expect("open raft");
            for (index, (key, value)) in [
                ("/apps/service/a", b"a".as_slice()),
                ("/apps/service/b", b"b".as_slice()),
                ("/other/service/c", b"c".as_slice()),
            ]
            .into_iter()
            .enumerate()
            {
                let entry = node
                    .append_local_command(
                        1,
                        KvCommand::Op(KvOp::Put {
                            key: key.to_string(),
                            value: value.to_vec(),
                            lease_id: None,
                        }),
                    )
                    .expect("append raft value");
                node.commit_to(entry.index)
                    .unwrap_or_else(|error| panic!("commit raft value {index}: {error}"));
            }
        }

        let first = cache
            .current_get(node_id.clone(), "/apps/service/a")
            .expect("seed raft view cache")
            .expect("raft value");
        assert_eq!(first.value, b"a");

        let mut stale_store = InProcessKvStore::new();
        stale_store
            .put("/apps/service/stale", b"stale".to_vec(), None)
            .expect("seed stale cache");
        cache
            .write_snapshot(&stale_store.snapshot().expect("snapshot"))
            .expect("write stale materialized cache");
        let _held_node = cache
            .open_raft_node(node_id.clone())
            .expect("hold raft lock");

        assert_eq!(
            cache
                .current_get(node_id.clone(), "/apps/service/b")
                .expect("cached point read")
                .expect("raft value")
                .value,
            b"b"
        );
        assert!(
            cache
                .current_get(node_id.clone(), "/apps/service/stale")
                .expect("cached point read")
                .is_none(),
            "point reads must not fall back to stale materialized snapshots when a valid raft view is cached"
        );
        assert_eq!(
            cache
                .current_range_prefix(node_id, "/apps/service/")
                .expect("cached prefix read")
                .into_iter()
                .map(|entry| entry.key)
                .collect::<Vec<_>>(),
            vec!["/apps/service/a", "/apps/service/b"]
        );
    }

    #[test]
    fn local_cache_raft_view_cache_invalidates_after_wal_change() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-cache-raft-view-invalidate");
        let node_id =
            NodeId::from_legacy_named("node_local_cache_raft_view_invalidate").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        {
            let mut node = cache.open_raft_node(node_id.clone()).expect("open raft");
            let first = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/raft/first".to_string(),
                        value: b"first".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append first");
            node.commit_to(first.index).expect("commit first");
        }
        let first_view = cache
            .current_store(node_id.clone())
            .expect("seed raft view cache");
        assert!(first_view.get("/raft/first").is_some());
        assert!(first_view.get("/raft/second").is_none());

        {
            let mut node = cache.open_raft_node(node_id.clone()).expect("reopen raft");
            let second = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/raft/second".to_string(),
                        value: b"second".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append second");
            node.commit_to(second.index).expect("commit second");
        }

        let refreshed = cache
            .current_store(node_id)
            .expect("read after wal changed");
        assert!(refreshed.get("/raft/first").is_some());
        assert!(refreshed.get("/raft/second").is_some());
    }

    #[test]
    fn durable_raft_node_open_waits_for_transient_lock_holder() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-raft-lock-wait");
        let node_id = NodeId::from_legacy_named("node_raft_lock_wait").expect("node");
        let paths = KvWalPaths::new(root.join("raft"));
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let holder_node_id = node_id.clone();
        let holder_paths = paths.clone();
        let holder = std::thread::spawn(move || {
            let _node =
                DurableRaftKvNode::open(holder_node_id, holder_paths).expect("hold raft node");
            held_tx.send(()).expect("notify lock held");
            // Quorum command storage holds the node lock across network
            // replication. Exercise a critical section longer than the former
            // two-second admission bound so a legitimate overlapping operation
            // does not fail spuriously as `Busy`.
            std::thread::sleep(Duration::from_millis(2_100));
        });
        held_rx.recv().expect("wait for holder");

        let node = DurableRaftKvNode::open(node_id, paths).expect("wait for raft node lock");
        assert_eq!(node.last_log_index(), 0);
        holder.join().expect("join holder");
    }

    #[test]
    fn raft_node_lock_retry_delay_backs_off_and_caps() {
        assert_eq!(raft_node_lock_retry_delay(0), RAFT_NODE_LOCK_RETRY_INITIAL);
        assert_eq!(
            raft_node_lock_retry_delay(1),
            RAFT_NODE_LOCK_RETRY_INITIAL * 2
        );
        assert_eq!(
            raft_node_lock_retry_delay(4),
            RAFT_NODE_LOCK_RETRY_INITIAL * 16
        );
        assert_eq!(raft_node_lock_retry_delay(5), RAFT_NODE_LOCK_RETRY_MAX);
        assert_eq!(raft_node_lock_retry_delay(32), RAFT_NODE_LOCK_RETRY_MAX);
    }

    #[test]
    fn local_cache_reads_entries_without_exposing_snapshot_files() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-cache-read-interface");
        let node_id = NodeId::from_legacy_named("node_local_cache_read").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        let mut store = InProcessKvStore::new();
        store
            .put_serde("/dfs/services/content/a", &"node-a", None)
            .expect("put a");
        store
            .put_serde("/dfs/services/content/b", &"node-b", None)
            .expect("put b");
        cache
            .write_snapshot(&store.snapshot().expect("snapshot"))
            .expect("write cache snapshot");

        assert_eq!(
            cache
                .current_get_serde::<String>(node_id.clone(), "/dfs/services/content/a")
                .expect("read value"),
            Some("node-a".to_string())
        );
        assert_eq!(
            cache
                .current_range_prefix_serde::<String>(node_id, "/dfs/services/content/")
                .expect("range values"),
            vec!["node-a".to_string(), "node-b".to_string()]
        );
    }

    #[test]
    fn local_cache_typed_prefix_reads_are_bounded() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-cache-typed-range-limit");
        let node_id =
            NodeId::from_legacy_named("node_local_cache_typed_range_limit").expect("node");
        let cache = KvLocalCache::new(root.join("cache.sobj"), root.join("raft"));
        let mut store = InProcessKvStore::new();
        for key in [
            "/dfs/services/content/a",
            "/dfs/services/content/b",
            "/dfs/services/content/c",
        ] {
            store.put_serde(key, &key.to_string(), None).expect("put");
        }
        cache
            .write_snapshot(&store.snapshot().expect("snapshot"))
            .expect("write cache snapshot");

        let error = cache
            .current_range_prefix_serde_limited_by_payload_bytes::<String>(
                node_id.clone(),
                "/dfs/services/content/",
                2,
                usize::MAX,
            )
            .expect_err("entry limit");
        assert_eq!(
            error,
            KvError::RangeLimit {
                prefix: "/dfs/services/content/".to_string(),
                max_entries: 2,
            }
        );

        let error = cache
            .current_range_prefix_serde_limited_by_payload_bytes::<String>(
                node_id,
                "/dfs/services/content/",
                3,
                1,
            )
            .expect_err("payload limit");
        assert!(matches!(
            error,
            KvError::RangePayloadLimit {
                ref prefix,
                max_bytes: 1,
                ..
            } if prefix == "/dfs/services/content/"
        ));
    }

    #[test]
    fn compacted_revision_rejects_old_watches() {
        let mut store = InProcessKvStore::new();
        store.put("/a", b"1".to_vec(), None).expect("put");
        store.compact(KvRevision(1)).expect("compact");

        let error = store
            .watch_prefix("/", KvRevision(1))
            .expect_err("compacted watch");
        assert!(matches!(error, KvError::Compacted { .. }));
    }

    #[test]
    fn raft_cluster_replicates_committed_writes_to_online_voters() {
        let node_a = NodeId::from_legacy_named("node_a").expect("node");
        let node_b = NodeId::from_legacy_named("node_b").expect("node");
        let node_c = NodeId::from_legacy_named("node_c").expect("node");
        let mut cluster =
            InProcessRaftKvCluster::new(vec![node_a.clone(), node_b.clone(), node_c.clone()])
                .expect("cluster");

        cluster.put("/cluster/meta", b"ok".to_vec()).expect("put");

        assert_eq!(
            cluster
                .store(&node_b)
                .expect("store")
                .get("/cluster/meta")
                .expect("entry")
                .value,
            b"ok"
        );
        assert_eq!(
            cluster.store(&node_c).expect("store").revision(),
            KvRevision(1)
        );
    }

    #[test]
    fn raft_cluster_rejects_writes_without_quorum() {
        let node_a = NodeId::from_legacy_named("node_a").expect("node");
        let node_b = NodeId::from_legacy_named("node_b").expect("node");
        let node_c = NodeId::from_legacy_named("node_c").expect("node");
        let mut cluster =
            InProcessRaftKvCluster::new(vec![node_a.clone(), node_b.clone(), node_c.clone()])
                .expect("cluster");
        cluster.set_node_online(&node_b, false).unwrap();
        cluster.set_node_online(&node_c, false).unwrap();

        let error = cluster
            .put("/cluster/meta", b"no".to_vec())
            .expect_err("no quorum");

        assert!(matches!(error, KvError::QuorumUnavailable { .. }));
    }

    #[derive(Debug)]
    enum QuorumCommitTestError {
        Kv(KvError),
        ReadOnly(String),
    }

    impl std::fmt::Display for QuorumCommitTestError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Kv(error) => write!(formatter, "{error}"),
                Self::ReadOnly(detail) => write!(formatter, "cluster is read-only: {detail}"),
            }
        }
    }

    impl From<KvError> for QuorumCommitTestError {
        fn from(error: KvError) -> Self {
            Self::Kv(error)
        }
    }

    fn quorum_commit_test_state(local: &NodeId, remote: &NodeId) -> ClusterBootstrapState {
        let now = OffsetDateTime::now_utc();
        let mut state = ClusterBootstrapState::initialized_locally(
            Id::from_legacy_named("cluster_kv_quorum_driver").expect("cluster"),
            "kv quorum driver",
            local.clone(),
            "local",
            "pk-local",
            now,
        );
        let main_capability =
            sinomo_base::CapabilityName::new(sinomo_node::DAEMON_MAIN_RUN_CAPABILITY.to_string())
                .expect("main daemon capability");
        state.members[0].role = ClusterMemberRole::Voter;
        state.members[0].state = ClusterMemberState::Voter;
        state.members[0].capabilities = vec![main_capability.clone()];
        state.members[0].allowed_capabilities = vec![main_capability.clone()];
        let mut remote_member = state.members[0].clone();
        remote_member.node_id = remote.clone();
        remote_member.display_name = "remote".to_string();
        remote_member.node_public_key = "pk-remote".to_string();
        remote_member.joined_at = now;
        remote_member.updated_at = now;
        state.members.push(remote_member);
        state
    }

    #[derive(Default)]
    struct QuorumCommitTestHost {
        targets: Vec<NodeId>,
        matched_prefixes: BTreeMap<NodeId, (u64, u64)>,
        certified_prefixes: Vec<u64>,
        accepting_targets: BTreeSet<NodeId>,
        unverified_leader: bool,
        replayed: Option<(KvSnapshot, KvCommittedRequestRecord)>,
        appended: Option<KvLogEntry>,
        rejected_requests: Vec<KvRequestId>,
        unknown_requests: Vec<KvRequestId>,
        committed_indices: Vec<u64>,
        discarded: bool,
        replicated_targets: Vec<NodeId>,
        statuses: Vec<(NodeId, ClusterKvRaftTargetReplicationStatus)>,
        fanout_targets: Vec<NodeId>,
        released_for_quorum: usize,
        target_discovery_error: bool,
        target_discovery_delay: Option<Duration>,
        commit_appended_before_target_discovery_failure: bool,
        batch_replication_error: bool,
        commit_appended_before_batch_replication_failure: bool,
        batch_replication_started: bool,
        apply_error: bool,
        step_down_error: bool,
        preserved_and_stepped_down: bool,
        sequence_lock_calls: usize,
        fail_finalization_lock: bool,
        post_commit_publication_error: bool,
        post_commit_delivery_failure: bool,
        post_commit_release_error: bool,
        fanout_error: bool,
        materialization_error: bool,
    }

    impl QuorumCommitTestHost {
        fn record_appended_as_committed_replay(&mut self) -> Result<(), QuorumCommitTestError> {
            let entry = self.appended.clone().expect("appended proposal");
            self.replayed = Some((
                InProcessKvStore::new().snapshot()?,
                KvCommittedRequestRecord {
                    request_id: entry.request_id,
                    command_digest: kv_command_digest(&entry.command)?,
                    term: entry.term,
                    log_index: entry.index,
                    revision: KvRevision(1),
                    txn_response: None,
                },
            ));
            Ok(())
        }
    }

    fn test_authority(revision: KvRevision) -> KvAuthorityProof {
        KvAuthorityProof {
            term: 1,
            commit_index: 7,
            revision,
            basis: KvAuthorityBasis::CurrentTermQuorum {
                voter_acks: 2,
                required_quorum: 2,
            },
        }
    }

    impl ClusterKvRaftCommandStorage for QuorumCommitTestHost {
        type Error = QuorumCommitTestError;

        fn is_committed_observation_delivery_failure(error: &Self::Error) -> bool {
            matches!(
                error,
                QuorumCommitTestError::Kv(KvError::CommittedObservationDeliveryFailed { .. })
            )
        }

        fn kv_error(error: KvError) -> Self::Error {
            QuorumCommitTestError::from(error)
        }

        fn lock_cluster_raft_commit_sequence(
            &mut self,
        ) -> Result<Option<ClusterKvRaftCommitSequenceGuard>, Self::Error> {
            self.sequence_lock_calls = self.sequence_lock_calls.saturating_add(1);
            if self.fail_finalization_lock && self.sequence_lock_calls > 1 {
                return Err(QuorumCommitTestError::ReadOnly(
                    "injected finalization lock failure".to_string(),
                ));
            }
            Ok(None)
        }

        fn replay_cluster_raft_request_if_committed(
            &mut self,
            _request: &KvCommandRequest,
        ) -> Result<Option<(KvSnapshot, KvCommittedRequestRecord)>, Self::Error> {
            Ok(self.replayed.clone())
        }

        fn append_cluster_raft_request_uncommitted(
            &mut self,
            request: KvCommandRequest,
        ) -> Result<KvLogEntry, Self::Error> {
            let entry = KvLogEntry {
                index: 7,
                term: 1,
                request_id: request.request_id,
                command: request.command,
                revision: KvRevision(1),
            };
            self.appended = Some(entry.clone());
            Ok(entry)
        }

        fn release_cluster_raft_command_session_for_quorum(&mut self) {
            self.released_for_quorum = self.released_for_quorum.saturating_add(1);
        }

        fn record_cluster_raft_request_rejected_before_commit(
            &mut self,
            request: &KvCommandRequest,
            _failure: &KvAuthorityFailure,
        ) -> Result<(), Self::Error> {
            self.rejected_requests.push(request.request_id.clone());
            Ok(())
        }

        fn record_cluster_raft_request_unknown(
            &mut self,
            request: &KvCommandRequest,
            _detail: &str,
        ) -> Result<(), Self::Error> {
            self.unknown_requests.push(request.request_id.clone());
            Ok(())
        }

        fn discard_cluster_raft_uncommitted_tail_and_clear_leader(
            &mut self,
        ) -> Result<(), Self::Error> {
            self.discarded = true;
            Ok(())
        }

        fn step_down_preserving_cluster_raft_pending_entry(&mut self) -> Result<(), Self::Error> {
            self.preserved_and_stepped_down = true;
            if self.step_down_error {
                return Err(QuorumCommitTestError::ReadOnly(
                    "injected step-down failure".to_string(),
                ));
            }
            Ok(())
        }

        fn commit_cluster_raft_index_with_events(
            &mut self,
            index: u64,
        ) -> Result<ClusterKvRaftCommitResult, Self::Error> {
            if self.apply_error {
                return Err(QuorumCommitTestError::ReadOnly(
                    "injected local apply failure".to_string(),
                ));
            }
            self.committed_indices.push(index);
            let mut store = InProcessKvStore::new();
            if let Some(KvLogEntry {
                command:
                    KvCommand::Op(KvOp::Put {
                        key,
                        value,
                        lease_id,
                    }),
                ..
            }) = self.appended.clone()
            {
                store.put(key, value, lease_id)?;
            }
            Ok(ClusterKvRaftCommitResult {
                observation_receipt: None,
                snapshot: (store.snapshot().expect("snapshot")).into(),
                txn_response: None,
                events: (vec![test_kv_put_event(1, "/kv/quorum/fanout", b"ok")]).into(),
                committed_request: KvCommittedRequestRecord {
                    request_id: self.appended.as_ref().expect("appended").request_id.clone(),
                    command_digest: kv_command_digest(
                        &self.appended.as_ref().expect("appended").command,
                    )?,
                    term: 1,
                    log_index: index,
                    revision: store.revision(),
                    txn_response: None,
                },
            })
        }

        fn publish_cluster_raft_post_commit_observations(
            &mut self,
            _commit: Option<&ClusterKvRaftCompactCommitResult>,
        ) -> Result<(), Self::Error> {
            if self.post_commit_delivery_failure {
                return Err(KvError::CommittedObservationDeliveryFailed {
                    revision: Some(KvRevision(1)),
                    applied_index: Some(7),
                    failed_subscribers: 1,
                }
                .into());
            }
            if self.post_commit_publication_error {
                return Err(QuorumCommitTestError::ReadOnly(
                    "injected post-commit publication failure".to_string(),
                ));
            }
            Ok(())
        }

        fn materialize_cluster_raft_snapshot_after_commit(
            &mut self,
            request: &KvCommandRequest,
            index: u64,
            replayed_committed_request: bool,
        ) -> Result<KvSnapshot, Self::Error> {
            if self.materialization_error {
                return Err(QuorumCommitTestError::ReadOnly(
                    "injected full-view materialization failure".to_string(),
                ));
            }
            if replayed_committed_request {
                return self
                    .replay_cluster_raft_request_if_committed(request)?
                    .map(|(snapshot, _)| snapshot)
                    .ok_or_else(|| KvError::MissingCommittedEntry { index }.into());
            }
            self.commit_cluster_raft_index_with_events(index)
                .map(|result| std::sync::Arc::unwrap_or_clone(result.snapshot))
        }
    }

    impl ClusterKvRaftQuorumCommitHost for QuorumCommitTestHost {
        type Target = NodeId;

        fn local_has_verified_raft_leadership(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<bool, Self::Error> {
            Ok(!self.unverified_leader)
        }

        fn remote_voter_targets(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<Vec<Self::Target>, Self::Error> {
            if self.target_discovery_error {
                if self.commit_appended_before_target_discovery_failure {
                    self.record_appended_as_committed_replay()?;
                }
                return Err(QuorumCommitTestError::ReadOnly(
                    "injected target discovery failure".to_string(),
                ));
            }
            Ok(self.targets.clone())
        }

        fn target_node_id<'a>(&self, target: &'a Self::Target) -> &'a NodeId {
            target
        }

        fn replicate_cluster_raft_to_target(
            &mut self,
            state: &ClusterBootstrapState,
            target: &Self::Target,
            _timeout: Duration,
        ) -> Result<ClusterRaftAppendResponse, Self::Error> {
            self.replicated_targets.push(target.clone());
            Ok(ClusterRaftAppendResponse {
                accepted: self.accepting_targets.contains(target),
                detail: "test append".to_string(),
                state: state.clone(),
                append: RaftAppendEntriesResponse {
                    term: 1,
                    success: self.accepting_targets.contains(target),
                    match_index: 7,
                },
                read_index_gap: None,
            })
        }

        fn record_target_replication_status(
            &mut self,
            _state: &ClusterBootstrapState,
            target: &Self::Target,
            status: ClusterKvRaftTargetReplicationStatus,
            _latency_ms: Option<u64>,
        ) -> Result<(), Self::Error> {
            self.statuses.push((target.clone(), status));
            Ok(())
        }

        fn fan_out_committed_cluster_raft_command(
            &mut self,
            _state: ClusterBootstrapState,
            _events: std::sync::Arc<Vec<KvEvent>>,
            targets: Vec<Self::Target>,
        ) -> Result<(), Self::Error> {
            self.fanout_targets = targets;
            if self.fanout_error {
                return Err(QuorumCommitTestError::ReadOnly(
                    "injected committed fanout failure".to_string(),
                ));
            }
            Ok(())
        }

        fn cluster_authority_error(&mut self, failure: KvAuthorityFailure) -> Self::Error {
            QuorumCommitTestError::ReadOnly(failure.detail)
        }
    }

    impl ClusterKvRaftQuorumCommitAsyncHost for QuorumCommitTestHost {
        type Error = QuorumCommitTestError;

        fn is_committed_observation_delivery_failure(error: &Self::Error) -> bool {
            matches!(
                error,
                QuorumCommitTestError::Kv(KvError::CommittedObservationDeliveryFailed { .. })
            )
        }

        fn kv_error(error: KvError) -> Self::Error {
            QuorumCommitTestError::from(error)
        }
        type Target = NodeId;

        fn lock_cluster_raft_commit_sequence_async<'a>(
            &'a mut self,
        ) -> ClusterKvRaftQuorumFuture<'a, Option<ClusterKvRaftCommitSequenceGuard>, Self::Error>
        {
            Box::pin(async move {
                self.sequence_lock_calls = self.sequence_lock_calls.saturating_add(1);
                if self.fail_finalization_lock && self.sequence_lock_calls > 1 {
                    return Err(QuorumCommitTestError::ReadOnly(
                        "injected finalization lock failure".to_string(),
                    ));
                }
                Ok(None)
            })
        }

        fn local_has_verified_raft_leadership_async<'a>(
            &'a mut self,
            _state: &'a ClusterBootstrapState,
        ) -> ClusterKvRaftQuorumFuture<'a, bool, Self::Error> {
            Box::pin(async move { Ok(!self.unverified_leader) })
        }

        fn replay_cluster_raft_request_if_committed_async<'a>(
            &'a mut self,
            _request: &'a KvCommandRequest,
        ) -> ClusterKvRaftQuorumFuture<
            'a,
            Option<(KvSnapshot, KvCommittedRequestRecord)>,
            Self::Error,
        > {
            Box::pin(async move { Ok(self.replayed.clone()) })
        }

        fn append_cluster_raft_request_uncommitted_async<'a>(
            &'a mut self,
            request: KvCommandRequest,
        ) -> ClusterKvRaftQuorumFuture<'a, KvLogEntry, Self::Error> {
            Box::pin(async move {
                ClusterKvRaftCommandStorage::append_cluster_raft_request_uncommitted(self, request)
            })
        }

        fn release_cluster_raft_command_session_for_quorum_async<'a>(
            &'a mut self,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                ClusterKvRaftCommandStorage::release_cluster_raft_command_session_for_quorum(self);
                Ok(())
            })
        }

        fn record_cluster_raft_request_rejected_before_commit_async<'a>(
            &'a mut self,
            request: &'a KvCommandRequest,
            failure: &'a KvAuthorityFailure,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                ClusterKvRaftCommandStorage::record_cluster_raft_request_rejected_before_commit(
                    self, request, failure,
                )
            })
        }

        fn record_cluster_raft_request_unknown_async<'a>(
            &'a mut self,
            request: &'a KvCommandRequest,
            detail: &'a str,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                ClusterKvRaftCommandStorage::record_cluster_raft_request_unknown(
                    self, request, detail,
                )
            })
        }

        fn discard_cluster_raft_uncommitted_tail_and_clear_leader_async<'a>(
            &'a mut self,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                ClusterKvRaftCommandStorage::discard_cluster_raft_uncommitted_tail_and_clear_leader(
                    self,
                )
            })
        }

        fn step_down_preserving_cluster_raft_pending_entry_async<'a>(
            &'a mut self,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                ClusterKvRaftCommandStorage::step_down_preserving_cluster_raft_pending_entry(self)
            })
        }

        fn commit_cluster_raft_acknowledged_prefix_compact_async<'a>(
            &'a mut self,
            index: u64,
            acknowledged_index: u64,
        ) -> ClusterKvRaftQuorumFuture<'a, ClusterKvRaftCompactCommitResult, Self::Error> {
            self.certified_prefixes.push(acknowledged_index);
            self.commit_cluster_raft_index_compact_async(index)
        }

        fn commit_cluster_raft_index_with_events_async<'a>(
            &'a mut self,
            index: u64,
        ) -> ClusterKvRaftQuorumFuture<'a, ClusterKvRaftCommitResult, Self::Error> {
            Box::pin(async move {
                ClusterKvRaftCommandStorage::commit_cluster_raft_index_with_events(self, index)
            })
        }

        fn release_cluster_raft_command_session_after_commit_async<'a>(
            &'a mut self,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                if self.post_commit_release_error {
                    return Err(QuorumCommitTestError::ReadOnly(
                        "injected post-commit session release failure".to_string(),
                    ));
                }
                Ok(())
            })
        }

        fn publish_cluster_raft_post_commit_observations_async<'a>(
            &'a mut self,
            _commit: Option<&'a ClusterKvRaftCompactCommitResult>,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                if self.post_commit_delivery_failure {
                    return Err(KvError::CommittedObservationDeliveryFailed {
                        revision: Some(KvRevision(1)),
                        applied_index: Some(7),
                        failed_subscribers: 1,
                    }
                    .into());
                }
                if self.post_commit_publication_error {
                    return Err(QuorumCommitTestError::ReadOnly(
                        "injected post-commit publication failure".to_string(),
                    ));
                }
                Ok(())
            })
        }

        fn materialize_cluster_raft_snapshot_after_commit_async<'a>(
            &'a mut self,
            request: &'a KvCommandRequest,
            index: u64,
            replayed_committed_request: bool,
        ) -> ClusterKvRaftQuorumFuture<'a, KvSnapshot, Self::Error> {
            Box::pin(async move {
                if self.materialization_error {
                    return Err(QuorumCommitTestError::ReadOnly(
                        "injected full-view materialization failure".to_string(),
                    ));
                }
                if replayed_committed_request {
                    return self
                        .replay_cluster_raft_request_if_committed_async(request)
                        .await?
                        .map(|(snapshot, _)| snapshot)
                        .ok_or_else(|| KvError::MissingCommittedEntry { index }.into());
                }
                self.commit_cluster_raft_index_with_events_async(index)
                    .await
                    .map(|result| std::sync::Arc::unwrap_or_clone(result.snapshot))
            })
        }

        fn remote_voter_targets_async<'a>(
            &'a mut self,
            _state: &'a ClusterBootstrapState,
        ) -> ClusterKvRaftQuorumFuture<'a, Vec<Self::Target>, Self::Error> {
            Box::pin(async move {
                if let Some(delay) = self.target_discovery_delay {
                    tokio::time::sleep(delay).await;
                }
                if self.target_discovery_error {
                    return Err(QuorumCommitTestError::ReadOnly(
                        "injected target discovery failure".to_string(),
                    ));
                }
                Ok(self.targets.clone())
            })
        }

        fn target_node_id<'a>(&self, target: &'a Self::Target) -> &'a NodeId {
            target
        }

        fn replicate_cluster_raft_to_target_async<'a>(
            &'a mut self,
            state: &'a ClusterBootstrapState,
            target: &'a Self::Target,
            _timeout: Duration,
        ) -> ClusterKvRaftQuorumFuture<'a, ClusterRaftAppendResponse, Self::Error> {
            Box::pin(async move {
                self.replicated_targets.push(target.clone());
                Ok(ClusterRaftAppendResponse {
                    accepted: self.accepting_targets.contains(target),
                    detail: "test append".to_string(),
                    state: state.clone(),
                    append: RaftAppendEntriesResponse {
                        term: self.matched_prefixes.get(target).map_or(1, |pair| pair.0),
                        success: self.accepting_targets.contains(target),
                        match_index: self.matched_prefixes.get(target).map_or(7, |pair| pair.1),
                    },
                    read_index_gap: None,
                })
            })
        }

        fn replicate_cluster_raft_to_quorum_async<'a>(
            &'a mut self,
            state: &'a ClusterBootstrapState,
            targets: Vec<Self::Target>,
            required_remote_acks: usize,
            timeout: Duration,
        ) -> ClusterKvRaftQuorumFuture<
            'a,
            ClusterKvRaftTargetReplicationAttempts<Self::Target, Self::Error>,
            Self::Error,
        > {
            Box::pin(async move {
                self.batch_replication_started = !targets.is_empty();
                if self.batch_replication_error {
                    if self.commit_appended_before_batch_replication_failure {
                        self.record_appended_as_committed_replay()?;
                    }
                    return Err(QuorumCommitTestError::ReadOnly(
                        "injected possibly-applied batch replication failure".to_string(),
                    ));
                }

                let deadline = Instant::now() + timeout;
                let mut accepted = 0_usize;
                let mut attempted = BTreeSet::new();
                let mut attempts = Vec::new();
                for target in targets {
                    if accepted >= required_remote_acks || !attempted.insert(target.clone()) {
                        continue;
                    }
                    let remaining = deadline
                        .checked_duration_since(Instant::now())
                        .unwrap_or_default();
                    if remaining.is_zero() {
                        break;
                    }
                    let started = Instant::now();
                    let result = self
                        .replicate_cluster_raft_to_target_async(state, &target, remaining)
                        .await;
                    if result.as_ref().is_ok_and(|response| response.accepted) {
                        accepted = accepted.saturating_add(1);
                    }
                    attempts.push(ClusterKvRaftTargetReplicationAttempt {
                        target,
                        latency_ms: Some(
                            started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
                        ),
                        result,
                    });
                }
                Ok(attempts)
            })
        }

        fn record_target_replication_status_async<'a>(
            &'a mut self,
            _state: &'a ClusterBootstrapState,
            target: &'a Self::Target,
            status: ClusterKvRaftTargetReplicationStatus,
            _latency_ms: Option<u64>,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                self.statuses.push((target.clone(), status));
                Ok(())
            })
        }

        fn fan_out_committed_cluster_raft_command_async<'a>(
            &'a mut self,
            _state: ClusterBootstrapState,
            _events: std::sync::Arc<Vec<KvEvent>>,
            targets: Vec<Self::Target>,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                self.fanout_targets = targets;
                if self.fanout_error {
                    return Err(QuorumCommitTestError::ReadOnly(
                        "injected committed fanout failure".to_string(),
                    ));
                }
                Ok(())
            })
        }

        fn cluster_authority_error(&mut self, failure: KvAuthorityFailure) -> Self::Error {
            QuorumCommitTestError::ReadOnly(failure.detail)
        }
    }

    #[derive(Default)]
    struct TxnQuorumDriverTestHost {
        local_leader: bool,
        forwarded: Option<ClusterKvTxnCommitResult>,
        sync_forward_calls: usize,
        async_forward_calls: usize,
        committed_txns: usize,
        election_calls: usize,
        fail_election: bool,
        current_term: u64,
        reachable_voters: usize,
        authority_failures: Vec<KvAuthorityFailure>,
    }

    impl ClusterKvTxnQuorumHost for TxnQuorumDriverTestHost {
        type Error = QuorumCommitTestError;

        fn kv_error(error: KvError) -> Self::Error {
            QuorumCommitTestError::from(error)
        }

        fn local_is_raft_leader(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<bool, Self::Error> {
            Ok(self.local_leader)
        }

        fn forward_cluster_kv_txn_to_voter(
            &mut self,
            _state: &ClusterBootstrapState,
            _request: &KvTxnRequest,
        ) -> Result<Option<ClusterKvTxnCommitResult>, Self::Error> {
            self.sync_forward_calls = self.sync_forward_calls.saturating_add(1);
            Ok(self.forwarded.clone())
        }

        fn elect_cluster_raft_leader(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<bool, Self::Error> {
            self.election_calls = self.election_calls.saturating_add(1);
            self.current_term = self
                .current_term
                .saturating_add(CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP);
            if self.fail_election {
                return Ok(false);
            }
            self.local_leader = true;
            Ok(true)
        }

        fn reachable_voter_count(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<usize, Self::Error> {
            Ok(self.reachable_voters)
        }

        fn commit_cluster_raft_txn_with_quorum(
            &mut self,
            _state: &mut ClusterBootstrapState,
            request: KvTxnRequest,
        ) -> Result<ClusterKvRaftQuorumCommitResult, Self::Error> {
            self.committed_txns = self.committed_txns.saturating_add(1);
            let mut store = InProcessKvStore::new();
            let txn_response = store.txn(request.txn)?;
            Ok(ClusterKvRaftQuorumCommitResult {
                snapshot: store.snapshot().expect("snapshot"),
                txn_response: Some(txn_response),
                authority: test_authority(store.revision()),
                replayed_committed_request: false,
            })
        }

        fn cluster_authority_error(&mut self, failure: KvAuthorityFailure) -> Self::Error {
            self.authority_failures.push(failure.clone());
            QuorumCommitTestError::ReadOnly(failure.detail)
        }
    }

    impl ClusterKvTxnQuorumAsyncHost for TxnQuorumDriverTestHost {
        type Error = QuorumCommitTestError;

        fn kv_error(error: KvError) -> Self::Error {
            QuorumCommitTestError::from(error)
        }

        fn local_is_raft_leader_async<'a>(
            &'a mut self,
            _state: &'a ClusterBootstrapState,
        ) -> ClusterKvRaftQuorumFuture<'a, bool, Self::Error> {
            Box::pin(async move { Ok(self.local_leader) })
        }

        fn forward_cluster_kv_txn_to_voter_async<'a>(
            &'a mut self,
            _state: &'a ClusterBootstrapState,
            _request: &'a KvTxnRequest,
        ) -> ClusterKvRaftQuorumFuture<'a, Option<ClusterKvTxnCommitResult>, Self::Error> {
            Box::pin(async move {
                self.async_forward_calls = self.async_forward_calls.saturating_add(1);
                Ok(self.forwarded.clone())
            })
        }

        fn elect_cluster_raft_leader_async<'a>(
            &'a mut self,
            _state: &'a mut ClusterBootstrapState,
        ) -> ClusterKvRaftQuorumFuture<'a, bool, Self::Error> {
            Box::pin(async move {
                self.election_calls = self.election_calls.saturating_add(1);
                self.current_term = self
                    .current_term
                    .saturating_add(CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP);
                if self.fail_election {
                    return Ok(false);
                }
                self.local_leader = true;
                Ok(true)
            })
        }

        fn reachable_voter_count_async<'a>(
            &'a mut self,
            _state: &'a ClusterBootstrapState,
        ) -> ClusterKvRaftQuorumFuture<'a, usize, Self::Error> {
            Box::pin(async move { Ok(self.reachable_voters) })
        }

        fn commit_cluster_raft_txn_with_quorum_async<'a>(
            &'a mut self,
            _state: &'a mut ClusterBootstrapState,
            request: KvTxnRequest,
        ) -> ClusterKvRaftQuorumFuture<'a, ClusterKvRaftQuorumCommitResult, Self::Error> {
            Box::pin(async move {
                self.committed_txns = self.committed_txns.saturating_add(1);
                let mut store = InProcessKvStore::new();
                let txn_response = store.txn(request.txn)?;
                Ok(ClusterKvRaftQuorumCommitResult {
                    snapshot: store.snapshot().expect("snapshot"),
                    txn_response: Some(txn_response),
                    authority: test_authority(store.revision()),
                    replayed_committed_request: false,
                })
            })
        }

        fn cluster_authority_error(&mut self, failure: KvAuthorityFailure) -> Self::Error {
            self.authority_failures.push(failure.clone());
            QuorumCommitTestError::ReadOnly(failure.detail)
        }
    }

    /// Storage-backed quorum-commit host mirroring the production hosts: a
    /// shared on-disk raft store plus the commit-sequence lock. Used to prove
    /// concurrent committers no longer clobber each other's uncommitted
    /// entries (each append used to discard the other committer's tail, so the
    /// first commit step failed with `missing committed raft entry` and the
    /// publishers livelocked retrying).
    struct RacingCommitTestHost {
        kv_paths: ClusterKvPaths,
        node_id: NodeId,
        remote_targets: Vec<NodeId>,
        storage: Option<ClusterKvRaftLocalCommandStorage<fn(&str) -> bool>>,
        replication_entered: Option<std::sync::mpsc::SyncSender<()>>,
        replication_release: Option<Arc<(Mutex<bool>, Condvar)>>,
        session_released_before_fanout: bool,
        status_lock_acquired: bool,
        fanout_lock_acquired: bool,
    }

    impl RacingCommitTestHost {
        fn storage(&mut self) -> &mut ClusterKvRaftLocalCommandStorage<fn(&str) -> bool> {
            if self.storage.is_none() {
                self.storage = Some(ClusterKvRaftLocalCommandStorage::new(
                    self.kv_paths.raft_store(),
                    self.node_id.clone(),
                    cluster_kv_key_can_defer_materialized_snapshot as fn(&str) -> bool,
                ));
            }
            self.storage.as_mut().expect("racing storage")
        }
    }

    impl ClusterKvRaftCommandStorage for RacingCommitTestHost {
        type Error = QuorumCommitTestError;

        fn kv_error(error: KvError) -> Self::Error {
            QuorumCommitTestError::from(error)
        }

        fn lock_cluster_raft_commit_sequence(
            &mut self,
        ) -> Result<Option<ClusterKvRaftCommitSequenceGuard>, Self::Error> {
            lock_cluster_kv_commit_sequence(&self.kv_paths, CLUSTER_KV_COMMIT_SEQUENCE_LOCK_WAIT)
                .map(|file| Some(file.into()))
                .map_err(Into::into)
        }

        fn replay_cluster_raft_request_if_committed(
            &mut self,
            request: &KvCommandRequest,
        ) -> Result<Option<(KvSnapshot, KvCommittedRequestRecord)>, Self::Error> {
            let Some(record) = self.storage().replay_record_if_committed(request)? else {
                return Ok(None);
            };
            let snapshot = self.storage().read_index_snapshot()?;
            Ok(Some((snapshot, record)))
        }

        fn replay_cluster_raft_request_record_if_committed(
            &mut self,
            request: &KvCommandRequest,
        ) -> Result<Option<KvCommittedRequestRecord>, Self::Error> {
            self.storage()
                .replay_record_if_committed(request)
                .map_err(Into::into)
        }

        fn append_cluster_raft_request_uncommitted(
            &mut self,
            request: KvCommandRequest,
        ) -> Result<KvLogEntry, Self::Error> {
            self.storage()
                .append_uncommitted(request)
                .map_err(Into::into)
        }

        fn release_cluster_raft_command_session_for_quorum(&mut self) {
            self.storage().release_session_for_quorum();
        }

        fn record_cluster_raft_request_rejected_before_commit(
            &mut self,
            request: &KvCommandRequest,
            failure: &KvAuthorityFailure,
        ) -> Result<(), Self::Error> {
            mark_cluster_kv_request_rejected_before_commit(
                &self.kv_paths,
                request,
                failure.detail.clone(),
            )
            .map_err(Into::into)
        }

        fn record_cluster_raft_request_unknown(
            &mut self,
            request: &KvCommandRequest,
            detail: &str,
        ) -> Result<(), Self::Error> {
            mark_cluster_kv_request_unknown(&self.kv_paths, request, detail.to_string())
                .map_err(Into::into)
        }

        fn discard_cluster_raft_uncommitted_tail_and_clear_leader(
            &mut self,
        ) -> Result<(), Self::Error> {
            self.kv_paths
                .raft_store()
                .discard_uncommitted_tail_and_clear_leader(&self.node_id)
                .map(|_| ())
                .map_err(Into::into)
        }

        fn commit_cluster_raft_index_with_events(
            &mut self,
            index: u64,
        ) -> Result<ClusterKvRaftCommitResult, Self::Error> {
            let compact = self.storage().commit_index_compact(index)?;
            let snapshot = self.storage().read_index_snapshot()?;
            Ok(ClusterKvRaftCommitResult {
                observation_receipt: compact.observation_receipt,
                snapshot: snapshot.into(),
                txn_response: compact.txn_response,
                events: (compact.events).into(),
                committed_request: compact.committed_request,
            })
        }

        fn commit_cluster_raft_index_compact(
            &mut self,
            index: u64,
        ) -> Result<ClusterKvRaftCompactCommitResult, Self::Error> {
            self.storage()
                .commit_index_compact(index)
                .map_err(Into::into)
        }

        fn materialize_cluster_raft_snapshot_after_commit(
            &mut self,
            _request: &KvCommandRequest,
            _index: u64,
            _replayed_committed_request: bool,
        ) -> Result<KvSnapshot, Self::Error> {
            self.storage().read_index_snapshot().map_err(Into::into)
        }

        fn release_cluster_raft_command_session_after_commit(&mut self) {
            self.storage().release_session_after_commit();
            self.session_released_before_fanout = true;
        }
    }

    impl ClusterKvRaftQuorumCommitHost for RacingCommitTestHost {
        type Target = NodeId;

        fn local_has_verified_raft_leadership(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<bool, Self::Error> {
            Ok(true)
        }

        fn remote_voter_targets(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<Vec<Self::Target>, Self::Error> {
            Ok(self.remote_targets.clone())
        }

        fn target_node_id<'a>(&self, target: &'a Self::Target) -> &'a NodeId {
            target
        }

        fn replicate_cluster_raft_to_target(
            &mut self,
            state: &ClusterBootstrapState,
            _target: &Self::Target,
            _timeout: Duration,
        ) -> Result<ClusterRaftAppendResponse, Self::Error> {
            if let Some(entered) = self.replication_entered.as_ref() {
                let _ = entered.send(());
            }
            if let Some(release) = self.replication_release.as_ref() {
                let (released, ready) = &**release;
                let mut released = released.lock().expect("replication release mutex");
                while !*released {
                    released = ready.wait(released).expect("replication release wait");
                }
            }
            Ok(ClusterRaftAppendResponse {
                accepted: true,
                detail: "test remote voter accepted".to_string(),
                state: state.clone(),
                append: RaftAppendEntriesResponse {
                    term: 1,
                    success: true,
                    match_index: 1,
                },
                read_index_gap: None,
            })
        }

        fn record_target_replication_status(
            &mut self,
            _state: &ClusterBootstrapState,
            _target: &Self::Target,
            _status: ClusterKvRaftTargetReplicationStatus,
            _latency_ms: Option<u64>,
        ) -> Result<(), Self::Error> {
            let guard = lock_cluster_kv_commit_sequence(&self.kv_paths, Duration::from_millis(50))?;
            self.status_lock_acquired = true;
            drop(guard);
            Ok(())
        }

        fn fan_out_committed_cluster_raft_command(
            &mut self,
            _state: ClusterBootstrapState,
            _events: std::sync::Arc<Vec<KvEvent>>,
            _targets: Vec<Self::Target>,
        ) -> Result<(), Self::Error> {
            assert!(
                self.session_released_before_fanout,
                "durable command session must be released before fanout"
            );
            let guard = lock_cluster_kv_commit_sequence(&self.kv_paths, Duration::from_millis(50))?;
            self.fanout_lock_acquired = true;
            drop(guard);
            Ok(())
        }

        fn cluster_authority_error(&mut self, failure: KvAuthorityFailure) -> Self::Error {
            QuorumCommitTestError::ReadOnly(failure.detail)
        }
    }

    #[test]
    fn become_leader_refuses_terms_below_observed() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-become-leader-stale-term");
        let node_id = NodeId::from_legacy_named("node_become_leader_stale").expect("node");
        let mut node =
            DurableRaftKvNode::open(node_id, KvWalPaths::new(root.join("raft"))).expect("open");
        assert!(node.observe_term(10).expect("observe term"));
        assert!(matches!(
            node.become_leader(5),
            Err(KvError::StaleLeadershipTerm {
                term: 5,
                current_term: 10
            })
        ));
        node.become_leader(10)
            .expect("become leader at observed term");
        assert_eq!(node.hard_state().current_term, 10);
    }

    #[test]
    fn durable_raft_node_publishes_bounded_live_metric_state() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-live-metrics");
        let paths = ClusterKvPaths::new(&root);
        let node_id = NodeId::from_legacy_named("node_live_metrics").expect("node");
        let mut node =
            DurableRaftKvNode::open(node_id.clone(), paths.raft_wal_paths(&node_id)).expect("open");
        node.become_leader(7).expect("become leader");
        let entry = node
            .append_local_command(
                7,
                KvCommand::Op(KvOp::Put {
                    key: "/metrics/key".to_string(),
                    value: b"value".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append");
        node.commit_to(entry.index).expect("commit");
        node.save_snapshot().expect("snapshot");

        let metrics =
            read_cluster_kv_raft_live_metrics(&paths, &node_id).expect("live raft metrics");
        assert_eq!(metrics.current_term, 7);
        assert_eq!(metrics.leader_id.as_ref(), Some(&node_id));
        assert_eq!(metrics.commit_index, entry.index);
        assert_eq!(metrics.applied_index, entry.index);
        assert_eq!(metrics.last_log_index, entry.index);
        assert_eq!(metrics.snapshot_index, entry.index);
        assert_eq!(metrics.retained_log_entries, node.log().len());
    }

    #[test]
    fn quorum_commit_sequence_lock_serializes_concurrent_committers() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-commit-sequence-race");
        let kv_paths = ClusterKvPaths::new(&root);
        let local = NodeId::from_legacy_named("node_commit_sequence_race").expect("local");
        let remote = NodeId::from_legacy_named("node_commit_sequence_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        state.members.truncate(1); // single-voter cluster: quorum of one, no remote targets

        const COMMITS_PER_THREAD: u64 = 20;
        let threads = (0..2)
            .map(|writer| {
                let kv_paths = kv_paths.clone();
                let node_id = local.clone();
                let state = state.clone();
                std::thread::spawn(move || {
                    let mut host = RacingCommitTestHost {
                        kv_paths,
                        node_id,
                        remote_targets: Vec::new(),
                        storage: None,
                        replication_entered: None,
                        replication_release: None,
                        session_released_before_fanout: false,
                        status_lock_acquired: false,
                        fanout_lock_acquired: false,
                    };
                    let mut state = state;
                    for index in 0..COMMITS_PER_THREAD {
                        commit_cluster_kv_raft_command_with_quorum(
                            &mut state,
                            KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                                key: format!("/kv/race/{writer}/{index}"),
                                value: b"committed".to_vec(),
                                lease_id: None,
                            })),
                            ClusterKvRaftQuorumCommitOptions {
                                timeout: Duration::from_secs(5),
                            },
                            &mut host,
                        )
                        .unwrap_or_else(|error| {
                            panic!("writer {writer} commit {index} failed: {error}")
                        });
                    }
                })
            })
            .collect::<Vec<_>>();
        for thread in threads {
            thread.join().expect("writer thread");
        }

        let node = kv_paths
            .raft_store()
            .open_node(&local)
            .expect("reopen node");
        let total = 2 * COMMITS_PER_THREAD;
        assert_eq!(node.applied_index(), total);
        assert_eq!(node.last_log_index(), total);
        let snapshot = node.store().snapshot().expect("snapshot");
        for writer in 0..2 {
            for index in 0..COMMITS_PER_THREAD {
                assert!(
                    snapshot
                        .get(&format!("/kv/race/{writer}/{index}"))
                        .is_some(),
                    "missing committed key /kv/race/{writer}/{index}"
                );
            }
        }
    }

    #[test]
    fn blocked_voter_does_not_hold_commit_sequence_against_second_mutation() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-blocked-voter-pipeline");
        let kv_paths = ClusterKvPaths::new(&root);
        let local = NodeId::from_legacy_named("node_blocked_voter_pipeline_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_blocked_voter_pipeline_remote").expect("remote");
        let state = quorum_commit_test_state(&local, &remote);
        let validation_state = state.clone();
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let first_txn = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/kv/pipeline/first".to_string(),
                value: b"first".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let first_request_id = first_txn.request_id.clone();
        let first_command = first_txn.clone().into_command_request();
        let first_digest = first_command.digest().expect("first digest");
        let second_txn = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/kv/pipeline/second".to_string(),
                value: b"second".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let second_request_id = second_txn.request_id.clone();
        let second_command = second_txn.clone().into_command_request();
        let second_digest = second_command.digest().expect("second digest");

        let first_paths = kv_paths.clone();
        let first_node = local.clone();
        let first_remote = remote.clone();
        let first_state = state.clone();
        let first_release = Arc::clone(&release);
        let first = std::thread::spawn(move || {
            let mut state = first_state;
            let mut host = RacingCommitTestHost {
                kv_paths: first_paths,
                node_id: first_node,
                remote_targets: vec![first_remote],
                storage: None,
                replication_entered: Some(entered_tx),
                replication_release: Some(first_release),
                session_released_before_fanout: false,
                status_lock_acquired: false,
                fanout_lock_acquired: false,
            };
            commit_cluster_kv_raft_command_with_quorum(
                &mut state,
                first_command,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(5),
                },
                &mut host,
            )
        });

        if entered_rx.recv_timeout(Duration::from_secs(1)).is_err() {
            let (released, ready) = &*release;
            *released.lock().expect("release blocked voter") = true;
            ready.notify_all();
            let _ = first.join();
            panic!("first proposal did not enter voter replication");
        }

        let second_paths = kv_paths.clone();
        let second_node = local.clone();
        let second_state = state;
        let second_remote = remote;
        let (second_done_tx, second_done_rx) = std::sync::mpsc::sync_channel(1);
        let second = std::thread::spawn(move || {
            let mut state = second_state;
            let mut host = RacingCommitTestHost {
                kv_paths: second_paths,
                node_id: second_node,
                remote_targets: vec![second_remote],
                storage: None,
                replication_entered: None,
                replication_release: None,
                session_released_before_fanout: false,
                status_lock_acquired: false,
                fanout_lock_acquired: false,
            };
            let result = commit_cluster_kv_raft_command_with_quorum(
                &mut state,
                second_command,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(5),
                },
                &mut host,
            );
            let _ = second_done_tx.send(result);
        });

        let second_result = second_done_rx.recv_timeout(Duration::from_secs(1));
        let (released, ready) = &*release;
        *released.lock().expect("release blocked voter") = true;
        ready.notify_all();

        let second_result = second_result
            .expect("second proposal must complete while the first voter is blocked")
            .expect("second proposal commits inherited prefix");
        second.join().expect("join second proposal");
        let first_result = first
            .join()
            .expect("join first proposal")
            .expect("first proposal reconciles its already committed prefix");

        assert!(first_result.replayed_committed_request);
        assert!(matches!(
            first_result.authority.basis,
            KvAuthorityBasis::ExactCommittedRequest
        ));
        assert!(!second_result.replayed_committed_request);
        assert!(matches!(
            second_result.authority.basis,
            KvAuthorityBasis::CurrentTermQuorum { .. }
        ));
        let first_commit = ClusterKvTxnCommitResult {
            request_id: first_request_id,
            command_digest: first_digest,
            snapshot: first_result.snapshot,
            txn_response: first_result.txn_response,
            authority: first_result.authority,
            replayed_committed_request: first_result.replayed_committed_request,
        };
        let second_commit = ClusterKvTxnCommitResult {
            request_id: second_request_id,
            command_digest: second_digest,
            snapshot: second_result.snapshot,
            txn_response: second_result.txn_response,
            authority: second_result.authority,
            replayed_committed_request: second_result.replayed_committed_request,
        };
        validate_cluster_kv_txn_commit_response(&validation_state, &first_txn, &first_commit)
            .expect("earlier exact replay remains a valid full response");
        validate_cluster_kv_txn_commit_response(&validation_state, &second_txn, &second_commit)
            .expect("later fresh commit remains a valid full response");
        assert!(first_commit.txn_response.as_ref().unwrap().succeeded);
        assert!(second_commit.txn_response.as_ref().unwrap().succeeded);
        assert_eq!(
            first_commit.snapshot.revision,
            second_commit.snapshot.revision
        );

        let node = kv_paths
            .raft_store()
            .open_node(&local)
            .expect("inspect pipeline");
        assert_eq!(node.applied_index(), 2);
        assert_eq!(node.last_log_index(), 2);
        assert_eq!(
            node.store()
                .get("/kv/pipeline/first")
                .map(|entry| entry.value.as_slice()),
            Some(b"first".as_slice())
        );
        assert_eq!(
            node.store()
                .get("/kv/pipeline/second")
                .map(|entry| entry.value.as_slice()),
            Some(b"second".as_slice())
        );
    }

    #[test]
    fn quorum_commit_releases_sequence_lock_before_fanout() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-commit-fanout-unlocked");
        let kv_paths = ClusterKvPaths::new(&root);
        let local = NodeId::from_legacy_named("node_commit_fanout_unlocked").expect("local");
        let remote = NodeId::from_legacy_named("node_commit_fanout_unused").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        state.members.truncate(1);
        let mut host = RacingCommitTestHost {
            kv_paths,
            node_id: local,
            remote_targets: Vec::new(),
            storage: None,
            replication_entered: None,
            replication_release: None,
            session_released_before_fanout: false,
            status_lock_acquired: false,
            fanout_lock_acquired: false,
        };

        commit_cluster_kv_raft_command_with_quorum(
            &mut state,
            KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/kv/fanout/unlocked".to_string(),
                value: b"committed".to_vec(),
                lease_id: None,
            })),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect("commit and unlocked fanout");

        assert!(
            host.fanout_lock_acquired,
            "fanout must be able to acquire the sequence lock after durable apply"
        );
        assert!(host.session_released_before_fanout);
    }

    #[test]
    fn quorum_commit_releases_sequence_lock_before_replication_status_callbacks() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-commit-status-unlocked");
        let kv_paths = ClusterKvPaths::new(&root);
        let local = NodeId::from_legacy_named("node_commit_status_unlocked").expect("local");
        let remote = NodeId::from_legacy_named("node_commit_status_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = RacingCommitTestHost {
            kv_paths,
            node_id: local,
            remote_targets: vec![remote],
            storage: None,
            replication_entered: None,
            replication_release: None,
            session_released_before_fanout: false,
            status_lock_acquired: false,
            fanout_lock_acquired: false,
        };

        commit_cluster_kv_raft_command_with_quorum(
            &mut state,
            KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/kv/status/unlocked".to_string(),
                value: b"committed".to_vec(),
                lease_id: None,
            })),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect("commit with unlocked status callback");

        assert!(
            host.status_lock_acquired,
            "soft connectivity/status callbacks must run after the durable commit releases the proposal lock"
        );
    }

    #[test]
    fn kv_txn_quorum_driver_commits_when_local_voter_is_leader() {
        let local = NodeId::from_legacy_named("node_txn_driver_local").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_driver_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = TxnQuorumDriverTestHost {
            local_leader: true,
            reachable_voters: 2,
            ..TxnQuorumDriverTestHost::default()
        };

        let result = commit_cluster_kv_txn_with_quorum_with_host(
            &mut state,
            KvTxnRequest::generated(KvTxn {
                compares: Vec::new(),
                success: vec![KvOp::Put {
                    key: "/kv/txn-driver/local".to_string(),
                    value: b"committed".to_vec(),
                    lease_id: None,
                }],
                failure: Vec::new(),
            }),
            ClusterKvTxnQuorumDriverOptions {
                allow_forwarding: false,
            },
            &mut host,
        )
        .expect("commit local leader txn");

        assert_eq!(host.committed_txns, 1);
        assert_eq!(host.election_calls, 0);
        assert_eq!(
            result
                .snapshot
                .get("/kv/txn-driver/local")
                .expect("committed key")
                .value,
            b"committed".to_vec()
        );
        assert_eq!(
            result.txn_response.expect("txn response").revision,
            result.snapshot.revision
        );
    }

    #[test]
    fn kv_txn_quorum_driver_forwards_when_local_node_is_not_voter() {
        let local = NodeId::from_legacy_named("node_txn_driver_learner").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_driver_voter").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        state.members[0].role = ClusterMemberRole::Learner;
        state.members[0].state = ClusterMemberState::Learner;
        let mut store = InProcessKvStore::new();
        let txn_response = store
            .txn(KvTxn {
                compares: Vec::new(),
                success: vec![KvOp::Put {
                    key: "/kv/txn-driver/forwarded".to_string(),
                    value: b"forwarded".to_vec(),
                    lease_id: None,
                }],
                failure: Vec::new(),
            })
            .expect("seed forwarded response");
        let request = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/kv/txn-driver/forwarded".to_string(),
                value: b"forwarded".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let forwarded = ClusterKvTxnCommitResult {
            request_id: request.request_id.clone(),
            command_digest: request
                .clone()
                .into_command_request()
                .digest()
                .expect("request digest"),
            snapshot: store.snapshot().expect("snapshot"),
            txn_response: Some(txn_response),
            authority: KvAuthorityProof {
                term: 1,
                commit_index: 7,
                revision: store.revision(),
                basis: KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 1,
                    required_quorum: 1,
                },
            },
            replayed_committed_request: false,
        };
        let mut host = TxnQuorumDriverTestHost {
            forwarded: Some(forwarded.clone()),
            reachable_voters: 1,
            ..TxnQuorumDriverTestHost::default()
        };

        let result = commit_cluster_kv_txn_with_quorum_with_host(
            &mut state,
            request,
            ClusterKvTxnQuorumDriverOptions {
                allow_forwarding: true,
            },
            &mut host,
        )
        .expect("forward learner txn");

        assert_eq!(result, forwarded);
        assert_eq!(host.committed_txns, 0);
        assert_eq!(host.election_calls, 0);
    }

    #[test]
    fn kv_txn_quorum_driver_accepts_exact_proof_for_leader_fenced_command() {
        let local = NodeId::from_legacy_named("node_txn_driver_fenced_learner").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_driver_fenced_voter").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        state.members[0].role = ClusterMemberRole::Learner;
        state.members[0].state = ClusterMemberState::Learner;
        let request = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/kv/txn-driver/fenced".to_string(),
                value: b"fenced".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let mut store = InProcessKvStore::new();
        let txn_response = store.txn(request.txn.clone()).expect("seed response");
        let mut snapshot = store.snapshot().expect("snapshot");
        let command_digest = KvCommandDigest([42; 32]);
        assert_ne!(
            command_digest,
            request
                .clone()
                .into_command_request()
                .digest()
                .expect("logical request digest")
        );
        snapshot.committed_requests.push(KvCommittedRequestRecord {
            request_id: request.request_id.clone(),
            command_digest,
            term: 1,
            log_index: 7,
            revision: snapshot.revision,
            txn_response: Some(txn_response.clone()),
        });
        let forwarded = ClusterKvTxnCommitResult {
            request_id: request.request_id.clone(),
            command_digest,
            snapshot,
            txn_response: Some(txn_response),
            authority: KvAuthorityProof {
                term: 1,
                commit_index: 7,
                revision: store.revision(),
                basis: KvAuthorityBasis::ExactCommittedRequest,
            },
            replayed_committed_request: true,
        };
        let mut host = TxnQuorumDriverTestHost {
            forwarded: Some(forwarded.clone()),
            reachable_voters: 1,
            ..TxnQuorumDriverTestHost::default()
        };

        let result = commit_cluster_kv_txn_with_quorum_with_host(
            &mut state,
            request,
            ClusterKvTxnQuorumDriverOptions {
                allow_forwarding: true,
            },
            &mut host,
        )
        .expect("accept exact proof for leader-fenced command");

        assert_eq!(result, forwarded);
    }

    #[test]
    fn compact_forwarded_txn_proof_binds_submitted_digest_for_fresh_and_replay() {
        let local = NodeId::from_legacy_named("node_compact_digest_learner").expect("local node");
        let remote = NodeId::from_legacy_named("node_compact_digest_voter").expect("remote node");
        let mut state = quorum_commit_test_state(&local, &remote);
        state.members[0].role = ClusterMemberRole::Learner;
        state.members[0].state = ClusterMemberState::Learner;
        let request = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/kv/compact-digest/bound".to_string(),
                value: b"value".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let submitted_command_digest = request
            .clone()
            .into_command_request()
            .digest()
            .expect("submitted digest");
        let txn_response = Some(KvTxnResponse {
            succeeded: true,
            revision: KvRevision(1),
            responses: Vec::new(),
        });

        for (basis, replayed_committed_request) in [
            (
                KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 1,
                    required_quorum: 1,
                },
                false,
            ),
            (KvAuthorityBasis::ExactCommittedRequest, true),
        ] {
            let valid = ClusterKvTxnCompactCommitResult {
                request_id: request.request_id.clone(),
                submitted_command_digest: Some(submitted_command_digest),
                // The authenticated leader may add authorization-fence
                // compares, so the durable digest is deliberately distinct.
                command_digest: KvCommandDigest([42; 32]),
                txn_response: txn_response.clone(),
                authority: KvAuthorityProof {
                    term: 1,
                    commit_index: 7,
                    revision: KvRevision(1),
                    basis,
                },
                replayed_committed_request,
            };
            validate_cluster_kv_txn_compact_commit_response(&state, &request, &valid)
                .expect("accept response bound to the submitted transaction");

            let mut mismatched = valid;
            mismatched.submitted_command_digest = Some(KvCommandDigest([99; 32]));
            let error =
                validate_cluster_kv_txn_compact_commit_response(&state, &request, &mismatched)
                    .expect_err("reject response for another submitted transaction");
            assert!(matches!(
                error,
                KvError::AuthorityUnavailable { detail }
                    if detail.contains("digest does not match")
            ));
        }
    }

    #[test]
    fn kv_txn_quorum_async_driver_validates_forwarded_learner_response_off_worker_stack() {
        let local = NodeId::from_legacy_named("node_txn_async_learner").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_async_voter").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        state.members[0].role = ClusterMemberRole::Learner;
        state.members[0].state = ClusterMemberState::Learner;
        let request = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/kv/txn-driver/async-forwarded".to_string(),
                value: b"forwarded".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let mut store = InProcessKvStore::new();
        let txn_response = store
            .txn(request.txn.clone())
            .expect("seed forwarded response");
        let forwarded = ClusterKvTxnCommitResult {
            request_id: request.request_id.clone(),
            command_digest: request
                .clone()
                .into_command_request()
                .digest()
                .expect("request digest"),
            snapshot: store.snapshot().expect("snapshot"),
            txn_response: Some(txn_response),
            authority: KvAuthorityProof {
                term: 1,
                commit_index: 7,
                revision: store.revision(),
                basis: KvAuthorityBasis::CurrentTermQuorum {
                    voter_acks: 1,
                    required_quorum: 1,
                },
            },
            replayed_committed_request: false,
        };
        let mut host = TxnQuorumDriverTestHost {
            forwarded: Some(forwarded.clone()),
            reachable_voters: 1,
            ..TxnQuorumDriverTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let result = runtime
            .block_on(commit_cluster_kv_txn_with_quorum_async_with_host(
                &mut state,
                request,
                ClusterKvTxnQuorumDriverOptions {
                    allow_forwarding: true,
                },
                &mut host,
            ))
            .expect("forward learner txn through async driver");

        assert_eq!(result, forwarded);
        assert_eq!(host.async_forward_calls, 1);
        assert_eq!(host.sync_forward_calls, 0);
        assert_eq!(host.committed_txns, 0);
        assert_eq!(host.election_calls, 0);
    }

    #[test]
    fn kv_txn_quorum_driver_rejects_forwarded_commit_without_matching_authority_evidence() {
        let local = NodeId::from_legacy_named("node_txn_driver_proof_learner").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_driver_proof_voter").expect("remote");
        let mut base_state = quorum_commit_test_state(&local, &remote);
        base_state.members[0].role = ClusterMemberRole::Learner;
        base_state.members[0].state = ClusterMemberState::Learner;
        let request = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/kv/txn-driver/unproven".to_string(),
                value: b"unproven".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let mut store = InProcessKvStore::new();
        let txn_response = store.txn(request.txn.clone()).expect("seed response");
        let snapshot = store.snapshot().expect("snapshot");
        let invalid = [
            (
                "wrong membership quorum",
                KvAuthorityProof {
                    term: 1,
                    commit_index: 7,
                    revision: snapshot.revision,
                    basis: KvAuthorityBasis::CurrentTermQuorum {
                        voter_acks: 2,
                        required_quorum: 2,
                    },
                },
                false,
            ),
            (
                "mismatched snapshot revision",
                KvAuthorityProof {
                    term: 1,
                    commit_index: 7,
                    revision: KvRevision::ZERO,
                    basis: KvAuthorityBasis::CurrentTermQuorum {
                        voter_acks: 1,
                        required_quorum: 1,
                    },
                },
                false,
            ),
            (
                "missing exact request record",
                KvAuthorityProof {
                    term: 1,
                    commit_index: 7,
                    revision: snapshot.revision,
                    basis: KvAuthorityBasis::ExactCommittedRequest,
                },
                true,
            ),
        ];

        for (case, authority, replayed_committed_request) in invalid {
            let mut state = base_state.clone();
            let mut host = TxnQuorumDriverTestHost {
                forwarded: Some(ClusterKvTxnCommitResult {
                    request_id: request.request_id.clone(),
                    command_digest: request
                        .clone()
                        .into_command_request()
                        .digest()
                        .expect("request digest"),
                    snapshot: snapshot.clone(),
                    txn_response: Some(txn_response.clone()),
                    authority,
                    replayed_committed_request,
                }),
                reachable_voters: 1,
                ..TxnQuorumDriverTestHost::default()
            };
            let error = commit_cluster_kv_txn_with_quorum_with_host(
                &mut state,
                request.clone(),
                ClusterKvTxnQuorumDriverOptions {
                    allow_forwarding: true,
                },
                &mut host,
            )
            .unwrap_err();
            assert!(
                matches!(
                    error,
                    QuorumCommitTestError::Kv(KvError::AuthorityUnavailable { .. })
                ),
                "{case}: {error}"
            );
        }
    }

    #[test]
    fn kv_txn_quorum_driver_forwarded_voter_never_starts_election() {
        let local = NodeId::from_legacy_named("node_txn_driver_forwarded_local").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_driver_forwarded_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = TxnQuorumDriverTestHost {
            current_term: 41,
            reachable_voters: 2,
            ..TxnQuorumDriverTestHost::default()
        };

        let error = commit_cluster_kv_txn_with_quorum_with_host(
            &mut state,
            KvTxnRequest::generated(KvTxn {
                compares: Vec::new(),
                success: vec![KvOp::Put {
                    key: "/kv/txn-driver/forwarded-rejected".to_string(),
                    value: b"rejected".to_vec(),
                    lease_id: None,
                }],
                failure: Vec::new(),
            }),
            ClusterKvTxnQuorumDriverOptions {
                allow_forwarding: false,
            },
            &mut host,
        )
        .expect_err("forwarded voter must not recover leadership by campaigning");

        assert!(matches!(
            error,
            QuorumCommitTestError::ReadOnly(ref detail)
                if detail == "forwarded cluster KV transaction reached a non-leader voter; forwarded requests do not start elections"
        ));
        assert_eq!(host.election_calls, 0);
        assert_eq!(host.current_term, 41);
        assert_eq!(host.committed_txns, 0);
        assert!(!host.local_leader);
    }

    #[test]
    fn kv_txn_quorum_driver_originating_voter_retains_election_behavior() {
        let local = NodeId::from_legacy_named("node_txn_driver_origin_local").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_driver_origin_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = TxnQuorumDriverTestHost {
            current_term: 41,
            reachable_voters: 2,
            ..TxnQuorumDriverTestHost::default()
        };

        let result = commit_cluster_kv_txn_with_quorum_with_host(
            &mut state,
            KvTxnRequest::generated(KvTxn {
                compares: Vec::new(),
                success: vec![KvOp::Put {
                    key: "/kv/txn-driver/origin-local-election".to_string(),
                    value: b"committed".to_vec(),
                    lease_id: None,
                }],
                failure: Vec::new(),
            }),
            ClusterKvTxnQuorumDriverOptions {
                allow_forwarding: true,
            },
            &mut host,
        );

        let result = result.expect("originating voter should retain local election behavior");
        assert_eq!(host.election_calls, 1);
        assert_eq!(
            host.current_term,
            41 + CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP
        );
        assert_eq!(host.committed_txns, 1);
        assert_eq!(
            result
                .snapshot
                .get("/kv/txn-driver/origin-local-election")
                .expect("committed key")
                .value,
            b"committed".to_vec()
        );
    }

    #[test]
    fn kv_txn_quorum_async_driver_forwarded_voter_never_starts_election() {
        let local = NodeId::from_legacy_named("node_txn_async_forwarded_local").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_async_forwarded_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = TxnQuorumDriverTestHost {
            current_term: 73,
            reachable_voters: 2,
            ..TxnQuorumDriverTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let error = runtime
            .block_on(commit_cluster_kv_txn_with_quorum_async_with_host(
                &mut state,
                KvTxnRequest::generated(KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::Put {
                        key: "/kv/txn-driver/async-forwarded-rejected".to_string(),
                        value: b"rejected".to_vec(),
                        lease_id: None,
                    }],
                    failure: Vec::new(),
                }),
                ClusterKvTxnQuorumDriverOptions {
                    allow_forwarding: false,
                },
                &mut host,
            ))
            .expect_err("forwarded voter must not recover leadership by campaigning");

        assert!(matches!(
            error,
            QuorumCommitTestError::ReadOnly(ref detail)
                if detail == "forwarded cluster KV transaction reached a non-leader voter; forwarded requests do not start elections"
        ));
        assert_eq!(host.election_calls, 0);
        assert_eq!(host.current_term, 73);
        assert_eq!(host.committed_txns, 0);
        assert!(!host.local_leader);
    }

    #[test]
    fn kv_txn_quorum_async_failure_retains_projected_term_and_revision_diagnostics() {
        let local = NodeId::from_legacy_named("node_txn_async_diagnostics_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_txn_async_diagnostics_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        state.term = 41;
        state.kv_revision = 73;
        let mut host = TxnQuorumDriverTestHost {
            fail_election: true,
            reachable_voters: 2,
            ..TxnQuorumDriverTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        runtime
            .block_on(commit_cluster_kv_txn_with_quorum_async_with_host(
                &mut state,
                KvTxnRequest::generated(KvTxn {
                    compares: Vec::new(),
                    success: Vec::new(),
                    failure: Vec::new(),
                }),
                ClusterKvTxnQuorumDriverOptions {
                    allow_forwarding: true,
                },
                &mut host,
            ))
            .expect_err("injected election failure must report unavailable authority");

        let failure = host
            .authority_failures
            .last()
            .expect("captured authority diagnostics");
        assert_eq!(failure.diagnostics.observed_term, 41);
        assert_eq!(failure.diagnostics.revision, KvRevision(73));
        assert_eq!(failure.diagnostics.reachable_voters, 2);
        assert_eq!(failure.diagnostics.required_quorum, 2);
    }

    #[test]
    fn kv_txn_quorum_async_driver_originating_voter_retains_election_behavior() {
        let local = NodeId::from_legacy_named("node_txn_async_origin_local").expect("local");
        let remote = NodeId::from_legacy_named("node_txn_async_origin_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = TxnQuorumDriverTestHost {
            current_term: 73,
            reachable_voters: 2,
            ..TxnQuorumDriverTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let result = runtime
            .block_on(commit_cluster_kv_txn_with_quorum_async_with_host(
                &mut state,
                KvTxnRequest::generated(KvTxn {
                    compares: Vec::new(),
                    success: vec![KvOp::Put {
                        key: "/kv/txn-driver/async-origin-local-election".to_string(),
                        value: b"committed".to_vec(),
                        lease_id: None,
                    }],
                    failure: Vec::new(),
                }),
                ClusterKvTxnQuorumDriverOptions {
                    allow_forwarding: true,
                },
                &mut host,
            ))
            .expect("originating voter should retain local election behavior");

        assert_eq!(host.election_calls, 1);
        assert_eq!(
            host.current_term,
            73 + CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP
        );
        assert_eq!(host.committed_txns, 1);
        assert_eq!(
            result
                .snapshot
                .get("/kv/txn-driver/async-origin-local-election")
                .expect("committed key")
                .value,
            b"committed".to_vec()
        );
    }

    struct AppendReplicationTestHost {
        last_index: u64,
        next_index_hint: Option<u64>,
        snapshot_only_at_catch_up_anchor: bool,
        requested_next_indices: Vec<u64>,
        responses: VecDeque<ClusterRaftAppendResponse>,
        sent_count: usize,
    }

    impl ClusterKvRaftAppendReplicationHost for AppendReplicationTestHost {
        type Error = QuorumCommitTestError;

        fn kv_error(error: KvError) -> Self::Error {
            QuorumCommitTestError::from(error)
        }
        type Target = NodeId;

        fn last_local_raft_log_index(
            &mut self,
            _state: &ClusterBootstrapState,
        ) -> Result<u64, Self::Error> {
            Ok(self.last_index)
        }

        fn raft_peer_progress_next_index_hint(
            &mut self,
            _state: &ClusterBootstrapState,
            _target: &Self::Target,
            _last_local_raft_log_index: u64,
        ) -> Option<u64> {
            self.next_index_hint
        }

        fn build_raft_append_request(
            &mut self,
            state: &ClusterBootstrapState,
            next_index: u64,
        ) -> Result<ClusterRaftAppendRequest, Self::Error> {
            self.requested_next_indices.push(next_index);
            Ok(ClusterRaftAppendRequest {
                state: state.clone(),
                read_index_probe: false,
                read_index_config_revision: None,
                append: RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 1,
                    leader_id: state.local_node_id.clone(),
                    prev_log_index: next_index.saturating_sub(1),
                    prev_log_term: 1,
                    entries: Vec::new(),
                    leader_commit: next_index.saturating_sub(1),
                },
                snapshot: (!self.snapshot_only_at_catch_up_anchor || next_index == 1).then(|| {
                    RaftSnapshot {
                        last_included_index: next_index.saturating_sub(1),
                        last_included_term: 1,
                        kv: (test_kv_snapshot_with_events(Vec::new())).into(),
                    }
                }),
            })
        }

        fn append_attempt_timeout(
            &mut self,
            _target: &Self::Target,
            remaining: Duration,
            _request: &ClusterRaftAppendRequest,
        ) -> Duration {
            remaining.min(Duration::from_secs(1))
        }

        fn on_raft_append_sent(&mut self) -> Result<(), Self::Error> {
            self.sent_count = self.sent_count.saturating_add(1);
            Ok(())
        }

        fn send_raft_append(
            &mut self,
            _target: &Self::Target,
            _request: &ClusterRaftAppendRequest,
            _timeout: Duration,
        ) -> Result<ClusterRaftAppendResponse, Self::Error> {
            self.responses
                .pop_front()
                .ok_or_else(|| QuorumCommitTestError::ReadOnly("missing append response".into()))
        }
    }

    struct DurableAppendReplicationTestHost {
        leader_store: ClusterKvRaftStore,
        follower: DurableRaftKvNode,
        requested_next_indices: Vec<u64>,
        sent_snapshot_flags: Vec<bool>,
    }

    impl ClusterKvRaftAppendReplicationHost for DurableAppendReplicationTestHost {
        type Error = QuorumCommitTestError;
        type Target = NodeId;

        fn kv_error(error: KvError) -> Self::Error {
            QuorumCommitTestError::from(error)
        }

        fn last_local_raft_log_index(
            &mut self,
            state: &ClusterBootstrapState,
        ) -> Result<u64, Self::Error> {
            self.leader_store
                .last_log_index(&state.local_node_id)
                .map_err(QuorumCommitTestError::from)
        }

        fn build_raft_append_request(
            &mut self,
            state: &ClusterBootstrapState,
            next_index: u64,
        ) -> Result<ClusterRaftAppendRequest, Self::Error> {
            self.requested_next_indices.push(next_index);
            self.leader_store
                .build_cluster_raft_append_request_from_next_index(state, next_index)
                .map_err(QuorumCommitTestError::from)
        }

        fn append_attempt_timeout(
            &mut self,
            _target: &Self::Target,
            remaining: Duration,
            _request: &ClusterRaftAppendRequest,
        ) -> Duration {
            remaining.min(Duration::from_secs(1))
        }

        fn send_raft_append(
            &mut self,
            _target: &Self::Target,
            request: &ClusterRaftAppendRequest,
            _timeout: Duration,
        ) -> Result<ClusterRaftAppendResponse, Self::Error> {
            self.sent_snapshot_flags.push(request.snapshot.is_some());
            let outcome = self
                .follower
                .apply_append_entries_with_optional_snapshot(
                    request.snapshot.clone(),
                    request.append.clone(),
                )
                .map_err(QuorumCommitTestError::from)?;
            Ok(ClusterRaftAppendResponse {
                accepted: outcome.response.success,
                detail: if outcome.response.success {
                    "test raft append applied".to_string()
                } else {
                    "test raft append rejected".to_string()
                },
                state: request.state.clone(),
                append: outcome.response,
                read_index_gap: None,
            })
        }
    }

    fn test_cluster_raft_append_response(
        state: &ClusterBootstrapState,
        accepted: bool,
        match_index: u64,
    ) -> ClusterRaftAppendResponse {
        ClusterRaftAppendResponse {
            accepted,
            detail: "test append".to_string(),
            state: state.clone(),
            append: RaftAppendEntriesResponse {
                term: 1,
                success: accepted,
                match_index,
            },
            read_index_gap: None,
        }
    }

    #[test]
    fn cluster_kv_raft_append_replication_retries_rejected_next_index_in_kv() {
        let local = NodeId::from_legacy_named("node_kv_append_replication_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_append_replication_remote").expect("remote");
        let state = quorum_commit_test_state(&local, &remote);
        let watch_event = test_kv_put_event(1, "/kv/append/watch", b"ok");
        let mut host = AppendReplicationTestHost {
            last_index: 5,
            next_index_hint: None,
            snapshot_only_at_catch_up_anchor: false,
            requested_next_indices: Vec::new(),
            responses: VecDeque::from([
                test_cluster_raft_append_response(&state, false, 2),
                test_cluster_raft_append_response(&state, true, 5),
            ]),
            sent_count: 0,
        };

        let outcome = replicate_cluster_kv_raft_to_target_with_host(
            &state,
            &remote,
            &[watch_event],
            ClusterKvRaftAppendReplicationOptions {
                max_attempts: 3,
                timeout: Duration::from_secs(5),
            },
            &mut host,
        )
        .expect("append replication");

        assert!(outcome.response.accepted);
        assert!(outcome.watch_event_fanout_needed);
        assert_eq!(host.requested_next_indices, vec![6, 3]);
        assert_eq!(host.sent_count, 2);
    }

    #[test]
    fn cluster_kv_raft_append_replication_resumes_from_peer_progress_hint() {
        let local = NodeId::from_legacy_named("node_kv_append_resume_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_append_resume_remote").expect("remote");
        let state = quorum_commit_test_state(&local, &remote);
        let mut host = AppendReplicationTestHost {
            last_index: 100,
            next_index_hint: Some(41),
            snapshot_only_at_catch_up_anchor: false,
            requested_next_indices: Vec::new(),
            responses: VecDeque::from([test_cluster_raft_append_response(&state, true, 100)]),
            sent_count: 0,
        };

        let outcome = replicate_cluster_kv_raft_to_target_with_host(
            &state,
            &remote,
            &[],
            ClusterKvRaftAppendReplicationOptions {
                max_attempts: 2,
                timeout: Duration::from_secs(5),
            },
            &mut host,
        )
        .expect("resume hinted append replication");

        assert!(outcome.response.accepted);
        assert_eq!(host.requested_next_indices, vec![41]);
        assert_eq!(host.sent_count, 1);
    }

    #[test]
    fn cluster_kv_raft_append_replication_backtracks_normally_from_stale_hint() {
        let local =
            NodeId::from_legacy_named("node_kv_append_hint_backtrack_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_append_hint_backtrack_remote").expect("remote");
        let state = quorum_commit_test_state(&local, &remote);
        let mut host = AppendReplicationTestHost {
            last_index: 10,
            next_index_hint: Some(7),
            snapshot_only_at_catch_up_anchor: false,
            requested_next_indices: Vec::new(),
            responses: VecDeque::from([
                test_cluster_raft_append_response(&state, false, 3),
                test_cluster_raft_append_response(&state, true, 10),
            ]),
            sent_count: 0,
        };

        let outcome = replicate_cluster_kv_raft_to_target_with_host(
            &state,
            &remote,
            &[],
            ClusterKvRaftAppendReplicationOptions {
                max_attempts: 3,
                timeout: Duration::from_secs(5),
            },
            &mut host,
        )
        .expect("backtrack from stale peer progress hint");

        assert!(outcome.response.accepted);
        assert_eq!(host.requested_next_indices, vec![7, 4]);
        assert_eq!(host.sent_count, 2);
    }

    #[test]
    fn cluster_kv_raft_append_replication_forces_catch_up_anchor_for_committed_conflict() {
        let local = NodeId::from_legacy_named("node_kv_append_conflict_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_append_conflict_remote").expect("remote");
        let state = quorum_commit_test_state(&local, &remote);
        let mut host = AppendReplicationTestHost {
            last_index: 5,
            next_index_hint: None,
            snapshot_only_at_catch_up_anchor: true,
            requested_next_indices: Vec::new(),
            responses: VecDeque::from([
                test_cluster_raft_append_response(&state, false, 4),
                test_cluster_raft_append_response(&state, false, 4),
                test_cluster_raft_append_response(&state, true, 5),
            ]),
            sent_count: 0,
        };

        let outcome = replicate_cluster_kv_raft_to_target_with_host(
            &state,
            &remote,
            &[],
            ClusterKvRaftAppendReplicationOptions {
                max_attempts: 3,
                timeout: Duration::from_secs(5),
            },
            &mut host,
        )
        .expect("append replication through committed conflict");

        assert!(outcome.response.accepted);
        assert_eq!(host.requested_next_indices, vec![6, 5, 1]);
        assert_eq!(host.sent_count, 3);
    }

    #[test]
    fn cluster_kv_raft_append_replication_refuses_committed_same_index_divergence() {
        let leader_root = temp_raft_root("sinomo-kv-replication-divergence-leader");
        let follower_root = temp_raft_root("sinomo-kv-replication-divergence-follower");
        let leader_id =
            NodeId::from_legacy_named("node_replication_divergence_leader").expect("leader node");
        let follower_id = NodeId::from_legacy_named("node_replication_divergence_follower")
            .expect("follower node");
        let state = quorum_commit_test_state(&leader_id, &follower_id);
        let leader_paths = ClusterKvPaths::new(leader_root.to_path_buf());
        let leader_store = ClusterKvRaftStore::new(
            leader_paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let leader_snapshot = {
            let mut leader =
                DurableRaftKvNode::open(leader_id.clone(), leader_paths.raft_wal_paths(&leader_id))
                    .expect("leader open");
            let committed = leader
                .append_local_command(
                    2,
                    KvCommand::Op(KvOp::Delete {
                        key: "/config/replication-divergence".to_string(),
                    }),
                )
                .expect("append authoritative committed entry");
            leader
                .commit_to(committed.index)
                .expect("commit authoritative entry");
            let snapshot = leader.save_snapshot().expect("save authoritative snapshot");
            leader.become_leader(3).expect("advance leader term");
            leader
                .append_local_command(
                    3,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/after-divergence".to_string(),
                        value: b"uncommitted-tail".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append leader tail");
            snapshot
        };

        let follower_paths = KvWalPaths::new(&follower_root);
        let mut follower = DurableRaftKvNode::open(follower_id.clone(), follower_paths.clone())
            .expect("follower open");
        let divergent = follower
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/config/replication-divergence".to_string(),
                    value: b"stale-local-value".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append divergent committed entry");
        follower
            .commit_to(divergent.index)
            .expect("commit divergent entry");
        assert!(leader_snapshot.kv.revision < follower.store().revision());
        let authority_heartbeat = follower
            .append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 3,
                leader_id: leader_id.clone(),
                prev_log_index: follower.applied_index(),
                prev_log_term: 1,
                entries: Vec::new(),
                leader_commit: follower.hard_state().commit_index,
            })
            .expect("establish current leader");
        assert!(authority_heartbeat.success);

        let mut host = DurableAppendReplicationTestHost {
            leader_store,
            follower,
            requested_next_indices: Vec::new(),
            sent_snapshot_flags: Vec::new(),
        };
        let outcome = replicate_cluster_kv_raft_to_target_with_host(
            &state,
            &follower_id,
            &[],
            ClusterKvRaftAppendReplicationOptions {
                max_attempts: 4,
                timeout: Duration::from_secs(5),
            },
            &mut host,
        )
        .expect("attempt replication against impossible committed divergence");

        assert!(
            !outcome.response.accepted,
            "a snapshot must not overwrite a follower's already committed entry at the same index"
        );
        assert_eq!(host.requested_next_indices, vec![3, 2, 1, 1]);
        assert_eq!(host.sent_snapshot_flags, vec![false, false, true, true]);
        assert_eq!(host.follower.applied_index(), 1);
        assert_eq!(host.follower.hard_state().commit_index, 1);
        assert_eq!(host.follower.term_at(1), Some(1));
        assert_eq!(host.follower.last_log_index(), 1);
        assert_eq!(host.follower.store().revision().0, 1);
        assert_eq!(
            host.follower
                .store()
                .get("/config/replication-divergence")
                .map(|entry| entry.value.as_slice()),
            Some(b"stale-local-value".as_slice())
        );
        drop(host);

        let reopened =
            DurableRaftKvNode::open(follower_id, follower_paths).expect("reopen refused follower");
        assert_eq!(reopened.applied_index(), 1);
        assert_eq!(reopened.hard_state().commit_index, 1);
        assert_eq!(reopened.term_at(1), Some(1));
        assert_eq!(reopened.last_log_index(), 1);
        assert_eq!(reopened.store().revision().0, 1);
        assert_eq!(
            reopened
                .store()
                .get("/config/replication-divergence")
                .map(|entry| entry.value.as_slice()),
            Some(b"stale-local-value".as_slice())
        );
    }

    #[test]
    fn cluster_kv_raft_quorum_driver_commits_after_remote_voter_ack() {
        let local = NodeId::from_legacy_named("node_kv_quorum_driver_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_quorum_driver_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote.clone()].into_iter().collect(),
            ..QuorumCommitTestHost::default()
        };

        let result = commit_cluster_kv_raft_command_with_quorum(
            &mut state,
            KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/kv/quorum/committed".to_string(),
                value: b"ok".to_vec(),
                lease_id: None,
            })),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect("quorum commit");

        assert_eq!(
            result
                .snapshot
                .get("/kv/quorum/committed")
                .expect("committed value")
                .value,
            b"ok".to_vec()
        );
        assert_eq!(host.committed_indices, vec![7]);
        assert_eq!(host.replicated_targets, vec![remote.clone()]);
        assert_eq!(
            host.statuses,
            vec![(
                remote.clone(),
                ClusterKvRaftTargetReplicationStatus::Accepted
            )]
        );
        assert_eq!(host.fanout_targets, vec![remote]);
        assert!(!host.discarded);
    }

    #[test]
    fn cluster_kv_raft_quorum_async_driver_commits_after_remote_voter_ack() {
        let local = NodeId::from_legacy_named("node_kv_quorum_async_driver_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_quorum_async_driver_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote.clone()].into_iter().collect(),
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let result = runtime
            .block_on(commit_cluster_kv_raft_command_with_quorum_async(
                &mut state,
                KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/kv/quorum/async-committed".to_string(),
                    value: b"ok".to_vec(),
                    lease_id: None,
                })),
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            ))
            .expect("async quorum commit");

        assert_eq!(
            result
                .snapshot
                .get("/kv/quorum/async-committed")
                .expect("committed value")
                .value,
            b"ok".to_vec()
        );
        assert_eq!(host.committed_indices, vec![7]);
        assert_eq!(host.replicated_targets, vec![remote.clone()]);
        assert_eq!(
            host.statuses,
            vec![(
                remote.clone(),
                ClusterKvRaftTargetReplicationStatus::Accepted
            )]
        );
        assert_eq!(host.fanout_targets, vec![remote]);
        assert!(!host.discarded);
    }

    #[test]
    fn committed_delivery_failure_reaches_sync_and_async_callers_after_fanout() {
        let local = NodeId::from_legacy_named("node_kv_delivery_error_local").unwrap();
        let remote = NodeId::from_legacy_named("node_kv_delivery_error_remote").unwrap();
        let command = || {
            KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/kv/delivery/error".into(),
                value: b"committed".to_vec(),
                lease_id: None,
            }))
        };
        let host = || QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote.clone()].into_iter().collect(),
            post_commit_delivery_failure: true,
            ..QuorumCommitTestHost::default()
        };
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut sync_host = host();
        let result = commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            command(),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut sync_host,
        );
        assert!(matches!(
            result,
            Err(QuorumCommitTestError::Kv(
                KvError::CommittedObservationDeliveryFailed { .. }
            ))
        ));
        assert_eq!(sync_host.committed_indices, vec![7]);
        assert_eq!(sync_host.fanout_targets, vec![remote.clone()]);
        assert!(
            sync_host.unknown_requests.is_empty(),
            "the committed identity remains committed"
        );
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut async_host = host();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(commit_cluster_kv_raft_command_compact_with_quorum_async(
            &mut state,
            command(),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut async_host,
        ));
        assert!(matches!(
            result,
            Err(QuorumCommitTestError::Kv(
                KvError::CommittedObservationDeliveryFailed { .. }
            ))
        ));
        assert_eq!(async_host.committed_indices, vec![7]);
        assert_eq!(async_host.fanout_targets, vec![remote]);
        assert!(async_host.unknown_requests.is_empty());
    }

    #[test]
    fn durable_sync_commit_is_not_reported_failed_when_post_commit_convergence_faults() {
        let local = NodeId::from_legacy_named("node_kv_postcommit_sync_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_postcommit_sync_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote.clone()].into_iter().collect(),
            post_commit_publication_error: true,
            fanout_error: true,
            ..QuorumCommitTestHost::default()
        };

        let result = commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/kv/postcommit/sync".to_string(),
                value: b"committed".to_vec(),
                lease_id: None,
            })),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect("post-commit observer and fanout faults cannot reverse durable success");

        assert!(!result.replayed_committed_request);
        assert_eq!(host.committed_indices, vec![7]);
        assert_eq!(host.fanout_targets, vec![remote]);
        assert!(host.unknown_requests.is_empty());
    }

    #[test]
    fn durable_async_commit_is_not_reported_failed_when_post_commit_convergence_faults() {
        let local = NodeId::from_legacy_named("node_kv_postcommit_async_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_postcommit_async_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote.clone()].into_iter().collect(),
            post_commit_release_error: true,
            post_commit_publication_error: true,
            fanout_error: true,
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let result = runtime
            .block_on(commit_cluster_kv_raft_command_compact_with_quorum_async(
                &mut state,
                KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/kv/postcommit/async".to_string(),
                    value: b"committed".to_vec(),
                    lease_id: None,
                })),
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            ))
            .expect(
                "post-commit release, observer, and fanout faults cannot reverse durable success",
            );

        assert!(!result.replayed_committed_request);
        assert_eq!(host.committed_indices, vec![7]);
        assert_eq!(host.fanout_targets, vec![remote]);
        assert!(host.unknown_requests.is_empty());
    }

    #[test]
    fn exact_committed_replay_is_not_reported_failed_when_publication_faults() {
        let local = NodeId::from_legacy_named("node_kv_replay_postcommit_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_replay_postcommit_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let snapshot = InProcessKvStore::new().snapshot().expect("snapshot");
        let record = KvCommittedRequestRecord {
            request_id: request.request_id.clone(),
            command_digest: request.digest().expect("digest"),
            term: 3,
            log_index: 12,
            revision: snapshot.revision,
            txn_response: None,
        };
        let mut sync_host = QuorumCommitTestHost {
            replayed: Some((snapshot.clone(), record.clone())),
            post_commit_publication_error: true,
            ..QuorumCommitTestHost::default()
        };

        let sync_result = commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            request.clone(),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut sync_host,
        )
        .expect("sync exact replay remains successful after publication fault");
        assert!(sync_result.replayed_committed_request);

        let mut async_host = QuorumCommitTestHost {
            replayed: Some((snapshot, record)),
            post_commit_release_error: true,
            post_commit_publication_error: true,
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let async_result = runtime
            .block_on(commit_cluster_kv_raft_command_compact_with_quorum_async(
                &mut state,
                request,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut async_host,
            ))
            .expect("async exact replay remains successful after publication fault");
        assert!(async_result.replayed_committed_request);
    }

    #[test]
    fn full_view_failure_returns_explicit_known_committed_coordinates() {
        let local = NodeId::from_legacy_named("node_kv_full_view_fault_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_full_view_fault_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let snapshot = InProcessKvStore::new().snapshot().expect("snapshot");
        let record = KvCommittedRequestRecord {
            request_id: request.request_id.clone(),
            command_digest: request.digest().expect("digest"),
            term: 11,
            log_index: 29,
            revision: KvRevision(37),
            txn_response: None,
        };
        let expected_request_id = request.request_id.clone();
        let assert_known_committed =
            |error: QuorumCommitTestError, expected_detail: &str| match error {
                QuorumCommitTestError::Kv(KvError::CommittedViewUnavailable {
                    request_id,
                    term,
                    log_index,
                    revision,
                    detail,
                }) => {
                    assert_eq!(request_id, expected_request_id);
                    assert_eq!(term, 11);
                    assert_eq!(log_index, 29);
                    assert_eq!(revision, KvRevision(37));
                    assert!(
                        detail.contains(expected_detail),
                        "unexpected detail: {detail}"
                    );
                }
                other => panic!("unexpected full-view error: {other}"),
            };
        let mut sync_host = QuorumCommitTestHost {
            replayed: Some((snapshot.clone(), record.clone())),
            materialization_error: true,
            ..QuorumCommitTestHost::default()
        };
        assert_known_committed(
            commit_cluster_kv_raft_command_with_quorum(
                &mut state,
                request.clone(),
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut sync_host,
            )
            .expect_err("sync full-view failure must retain committed coordinates"),
            "injected full-view materialization failure",
        );

        let mut async_host = QuorumCommitTestHost {
            replayed: Some((snapshot.clone(), record.clone())),
            materialization_error: true,
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        assert_known_committed(
            runtime
                .block_on(commit_cluster_kv_raft_command_with_quorum_async(
                    &mut state,
                    request.clone(),
                    ClusterKvRaftQuorumCommitOptions {
                        timeout: Duration::from_secs(1),
                    },
                    &mut async_host,
                ))
                .expect_err("async full-view failure must retain committed coordinates"),
            "injected full-view materialization failure",
        );

        let mut release_failure_host = QuorumCommitTestHost {
            replayed: Some((snapshot, record)),
            post_commit_release_error: true,
            ..QuorumCommitTestHost::default()
        };
        assert_known_committed(
            runtime
                .block_on(commit_cluster_kv_raft_command_with_quorum_async(
                    &mut state,
                    request,
                    ClusterKvRaftQuorumCommitOptions {
                        timeout: Duration::from_secs(1),
                    },
                    &mut release_failure_host,
                ))
                .expect_err("async full-view release failure must retain committed coordinates"),
            "releasing its Raft command session failed",
        );
    }

    #[test]
    fn sync_finalization_lock_failure_marks_unknown_and_preserves_entry() {
        let local = NodeId::from_legacy_named("node_finalize_lock_sync_local").expect("local");
        let remote = NodeId::from_legacy_named("node_finalize_lock_sync_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/kv/finalize-lock/sync".to_string(),
            value: b"ambiguous".to_vec(),
            lease_id: None,
        }));
        let request_id = request.request_id.clone();
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote].into_iter().collect(),
            fail_finalization_lock: true,
            ..QuorumCommitTestHost::default()
        };

        commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            request,
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect_err("finalization admission failure is an ambiguous outcome");

        assert_eq!(host.sequence_lock_calls, 2);
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert!(host.preserved_and_stepped_down);
        assert!(!host.discarded);
        assert!(host.committed_indices.is_empty());
    }

    #[test]
    fn async_finalization_lock_failure_marks_unknown_and_preserves_entry() {
        let local = NodeId::from_legacy_named("node_finalize_lock_async_local").expect("local");
        let remote = NodeId::from_legacy_named("node_finalize_lock_async_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/kv/finalize-lock/async".to_string(),
            value: b"ambiguous".to_vec(),
            lease_id: None,
        }));
        let request_id = request.request_id.clone();
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote].into_iter().collect(),
            fail_finalization_lock: true,
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        runtime
            .block_on(commit_cluster_kv_raft_command_compact_with_quorum_async(
                &mut state,
                request,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            ))
            .expect_err("async finalization admission failure is an ambiguous outcome");

        assert_eq!(host.sequence_lock_calls, 2);
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert!(host.preserved_and_stepped_down);
        assert!(!host.discarded);
        assert!(host.committed_indices.is_empty());
    }

    #[test]
    fn target_discovery_failure_after_pipeline_release_preserves_the_entry() {
        let local =
            NodeId::from_legacy_named("node_kv_target_discovery_failure_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_target_discovery_failure_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/kv/pipeline/target-discovery".to_string(),
            value: b"pending".to_vec(),
            lease_id: None,
        }));
        let mut host = QuorumCommitTestHost {
            targets: vec![remote],
            target_discovery_error: true,
            ..QuorumCommitTestHost::default()
        };

        commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            request.clone(),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect_err("target discovery must fail");

        assert!(
            !host.discarded,
            "a later pipelined proposal may already have inherited the entry"
        );
        assert!(host.preserved_and_stepped_down);
        assert_eq!(host.unknown_requests, vec![request.request_id]);
        assert!(host.replicated_targets.is_empty());
    }

    #[test]
    fn async_quorum_deadline_covers_remote_voter_discovery() {
        let local = NodeId::from_legacy_named("node_kv_discovery_deadline_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_discovery_deadline_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let request_id = request.request_id.clone();
        let mut host = QuorumCommitTestHost {
            targets: vec![remote],
            target_discovery_delay: Some(Duration::from_millis(250)),
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let started = Instant::now();
        let error = runtime
            .block_on(commit_cluster_kv_raft_command_compact_with_quorum_async(
                &mut state,
                request,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_millis(25),
                },
                &mut host,
            ))
            .expect_err("target discovery must share the quorum deadline");

        assert!(
            started.elapsed() < Duration::from_millis(200),
            "target selection escaped the absolute quorum deadline: {:?}",
            started.elapsed()
        );
        assert!(matches!(
            error,
            QuorumCommitTestError::Kv(KvError::AuthorityUnavailable { .. })
        ));
        assert!(!host.batch_replication_started);
        assert!(host.replicated_targets.is_empty());
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert!(host.preserved_and_stepped_down);
    }

    #[test]
    fn sync_pipeline_failure_returns_exact_replay_when_a_later_commit_applied_the_prefix() {
        let local = NodeId::from_legacy_named("node_kv_pipeline_replay_sync_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_pipeline_replay_sync_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/kv/pipeline/replay-sync".to_string(),
            value: b"committed-by-later-prefix".to_vec(),
            lease_id: None,
        }));
        let mut host = QuorumCommitTestHost {
            targets: vec![remote],
            target_discovery_error: true,
            commit_appended_before_target_discovery_failure: true,
            ..QuorumCommitTestHost::default()
        };

        let result = commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            request.clone(),
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect("later committed prefix must reconcile as exact replay");

        assert!(result.replayed_committed_request);
        assert_eq!(result.authority.commit_index, 7);
        assert_eq!(
            host.appended.as_ref().map(|entry| &entry.request_id),
            Some(&request.request_id)
        );
        assert!(!host.discarded);
        assert!(!host.preserved_and_stepped_down);
        assert!(host.unknown_requests.is_empty());
    }

    #[test]
    fn possibly_applied_async_batch_failure_preserves_entry_and_steps_down() {
        let local = NodeId::from_legacy_named("node_kv_batch_ambiguous_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_batch_ambiguous_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let request_id = request.request_id.clone();
        let mut host = QuorumCommitTestHost {
            targets: vec![remote],
            batch_replication_error: true,
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        runtime
            .block_on(commit_cluster_kv_raft_command_compact_with_quorum_async(
                &mut state,
                request,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            ))
            .expect_err("possibly-applied batch replication must fail closed");

        assert!(host.batch_replication_started);
        assert!(!host.discarded);
        assert!(host.preserved_and_stepped_down);
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert!(host.committed_indices.is_empty());
    }

    #[test]
    fn async_pipeline_failure_returns_exact_replay_when_a_later_commit_applied_the_prefix() {
        let local =
            NodeId::from_legacy_named("node_kv_pipeline_replay_async_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_pipeline_replay_async_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/kv/pipeline/replay-async".to_string(),
            value: b"committed-by-later-prefix".to_vec(),
            lease_id: None,
        }));
        let mut host = QuorumCommitTestHost {
            targets: vec![remote],
            batch_replication_error: true,
            commit_appended_before_batch_replication_failure: true,
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let result = runtime
            .block_on(commit_cluster_kv_raft_command_compact_with_quorum_async(
                &mut state,
                request.clone(),
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            ))
            .expect("later committed prefix must reconcile as exact replay");

        assert!(host.batch_replication_started);
        assert!(result.replayed_committed_request);
        assert_eq!(result.authority.commit_index, 7);
        assert_eq!(
            host.appended.as_ref().map(|entry| &entry.request_id),
            Some(&request.request_id)
        );
        assert!(!host.discarded);
        assert!(!host.preserved_and_stepped_down);
        assert!(host.unknown_requests.is_empty());
    }

    #[tokio::test]
    async fn grouped_finalization_uses_quorum_order_statistic_and_current_term() {
        let local = NodeId::from_legacy_named("prefix_local").unwrap();
        let remote = NodeId::from_legacy_named("prefix_remote").unwrap();
        for (second_term, second_index, expected) in [(1, 20, 20), (0, 50, 7), (1, 6, 7)] {
            let mut state = quorum_commit_test_state(&local, &remote);
            for name in ["prefix_b", "prefix_c", "prefix_d"] {
                let mut member = state.members[1].clone();
                member.node_id = NodeId::from_legacy_named(name).unwrap();
                state.members.push(member);
            }
            let second = state.members[2].node_id.clone();
            let mut host = QuorumCommitTestHost {
                targets: vec![remote.clone(), remote.clone(), second.clone()],
                accepting_targets: [remote.clone(), second.clone()].into_iter().collect(),
                matched_prefixes: [
                    (remote.clone(), (1, 50)),
                    (second, (second_term, second_index)),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            };
            let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/prefix".into(),
                value: vec![1],
                lease_id: None,
            }));
            commit_cluster_kv_raft_command_compact_with_quorum_async(
                &mut state,
                request,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            )
            .await
            .unwrap();
            assert_eq!(host.certified_prefixes, vec![expected]);
            assert_eq!(
                host.committed_indices,
                vec![7],
                "request result stays bound to its own index"
            );
        }
    }

    #[test]
    fn local_apply_failure_after_quorum_preserves_entry_and_steps_down() {
        let local = NodeId::from_legacy_named("node_kv_apply_failure_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_apply_failure_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let request_id = request.request_id.clone();
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            accepting_targets: [remote.clone()].into_iter().collect(),
            apply_error: true,
            ..QuorumCommitTestHost::default()
        };

        commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            request,
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect_err("local apply failure after quorum must fail closed");

        assert_eq!(host.replicated_targets, vec![remote]);
        assert!(!host.discarded);
        assert!(host.preserved_and_stepped_down);
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert!(host.committed_indices.is_empty());
    }

    #[test]
    fn default_async_raft_replication_counts_unique_node_acknowledgements() {
        let local =
            NodeId::from_legacy_named("node_kv_default_replication_dedupe_local").expect("local");
        let remote_a =
            NodeId::from_legacy_named("node_kv_default_replication_dedupe_a").expect("remote a");
        let remote_b =
            NodeId::from_legacy_named("node_kv_default_replication_dedupe_b").expect("remote b");
        let state = quorum_commit_test_state(&local, &remote_a);
        let mut host = QuorumCommitTestHost {
            accepting_targets: [remote_a.clone(), remote_b.clone()].into_iter().collect(),
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let attempts = runtime
            .block_on(
                <QuorumCommitTestHost as ClusterKvRaftQuorumCommitAsyncHost>::replicate_cluster_raft_to_quorum_async(
                    &mut host,
                    &state,
                    vec![remote_a.clone(), remote_a.clone(), remote_b.clone()],
                    2,
                    Duration::from_secs(1),
                ),
            )
            .expect("default replication");

        assert_eq!(
            attempts
                .into_iter()
                .map(|attempt| attempt.target)
                .collect::<Vec<_>>(),
            vec![remote_a.clone(), remote_b.clone()]
        );
        assert_eq!(host.replicated_targets, vec![remote_a, remote_b]);
    }

    #[test]
    fn cluster_kv_raft_quorum_async_driver_deduplicates_replication_targets() {
        let local = NodeId::from_legacy_named("node_kv_quorum_async_dedupe_local").expect("local");
        let remote_a =
            NodeId::from_legacy_named("node_kv_quorum_async_dedupe_a").expect("remote a");
        let remote_b =
            NodeId::from_legacy_named("node_kv_quorum_async_dedupe_b").expect("remote b");
        let remote_c =
            NodeId::from_legacy_named("node_kv_quorum_async_dedupe_c").expect("remote c");
        let mut state = quorum_commit_test_state(&local, &remote_a);
        for (node_id, name) in [
            (remote_b.clone(), "remote b"),
            (remote_c.clone(), "remote c"),
        ] {
            let mut member = state.members[1].clone();
            member.node_id = node_id;
            member.display_name = name.to_string();
            member.node_public_key = format!("pk-{name}");
            state.members.push(member);
        }
        assert_eq!(cluster_kv_raft_quorum_size_for_state(&state), 3);

        let mut host = QuorumCommitTestHost {
            targets: vec![remote_a.clone(), remote_a.clone(), remote_b.clone()],
            accepting_targets: [remote_a.clone(), remote_b.clone()].into_iter().collect(),
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let result = runtime
            .block_on(commit_cluster_kv_raft_command_with_quorum_async(
                &mut state,
                KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/kv/quorum/async-deduplicated".to_string(),
                    value: b"ok".to_vec(),
                    lease_id: None,
                })),
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            ))
            .expect("two unique remote acknowledgements should reach quorum");

        assert_eq!(
            result.authority.basis,
            KvAuthorityBasis::CurrentTermQuorum {
                voter_acks: 3,
                required_quorum: 3,
            }
        );
        assert_eq!(
            host.replicated_targets,
            vec![remote_a.clone(), remote_b.clone()],
            "the duplicate target must not consume an acknowledgement slot"
        );
        assert_eq!(
            host.statuses,
            vec![
                (
                    remote_a.clone(),
                    ClusterKvRaftTargetReplicationStatus::Accepted,
                ),
                (
                    remote_b.clone(),
                    ClusterKvRaftTargetReplicationStatus::Accepted,
                ),
            ]
        );
        assert_eq!(host.fanout_targets, vec![remote_a, remote_b]);
        assert!(!host.discarded);
    }

    #[test]
    fn cluster_kv_raft_quorum_driver_preserves_pipelined_entry_without_quorum() {
        let local =
            NodeId::from_legacy_named("node_kv_quorum_driver_no_quorum_local").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_quorum_driver_no_quorum_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            ..QuorumCommitTestHost::default()
        };

        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/kv/quorum/rejected".to_string(),
            value: b"no".to_vec(),
            lease_id: None,
        }));
        let request_id = request.request_id.clone();
        let error = commit_cluster_kv_raft_command_with_quorum(
            &mut state,
            request,
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_secs(1),
            },
            &mut host,
        )
        .expect_err("no quorum");

        assert!(matches!(error, QuorumCommitTestError::ReadOnly(_)));
        assert!(!host.discarded);
        assert!(host.preserved_and_stepped_down);
        assert!(host.committed_indices.is_empty());
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert_eq!(
            host.statuses,
            vec![(remote, ClusterKvRaftTargetReplicationStatus::Rejected)]
        );
    }

    #[test]
    fn cluster_kv_raft_quorum_async_driver_preserves_pipelined_entry_without_quorum() {
        let local = NodeId::from_legacy_named("node_kv_quorum_async_driver_no_quorum_local")
            .expect("local");
        let remote = NodeId::from_legacy_named("node_kv_quorum_async_driver_no_quorum_remote")
            .expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = QuorumCommitTestHost {
            targets: vec![remote.clone()],
            ..QuorumCommitTestHost::default()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/kv/quorum/async-rejected".to_string(),
            value: b"no".to_vec(),
            lease_id: None,
        }));
        let request_id = request.request_id.clone();
        let error = runtime
            .block_on(commit_cluster_kv_raft_command_with_quorum_async(
                &mut state,
                request,
                ClusterKvRaftQuorumCommitOptions {
                    timeout: Duration::from_secs(1),
                },
                &mut host,
            ))
            .expect_err("no quorum");

        assert!(matches!(error, QuorumCommitTestError::ReadOnly(_)));
        assert!(!host.discarded);
        assert!(host.preserved_and_stepped_down);
        assert!(host.committed_indices.is_empty());
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert_eq!(
            host.statuses,
            vec![(remote, ClusterKvRaftTargetReplicationStatus::Rejected)]
        );
    }

    #[test]
    fn local_read_succeeds_without_quorum_while_authoritative_read_fails_closed() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-local-vs-authoritative-read");
        let paths = ClusterKvPaths::new(&root);
        let local = NodeId::from_legacy_named("node_kv_local_read_without_quorum").expect("local");
        let remote =
            NodeId::from_legacy_named("node_kv_authoritative_read_without_quorum").expect("remote");
        paths
            .raft_store()
            .append_command_with_response(
                &local,
                KvCommand::Op(KvOp::Put {
                    key: "/kv/read/local".to_string(),
                    value: b"available".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("seed durable local value");

        let local_read = read_cluster_kv_local_snapshot(&paths, &local)
            .expect("local read must not require quorum");
        assert_eq!(
            local_read
                .value
                .get("/kv/read/local")
                .expect("local value")
                .value,
            b"available".to_vec()
        );
        assert_eq!(local_read.revision, local_read.value.revision);
        assert_eq!(local_read.applied_index, 1);

        let mut state = quorum_commit_test_state(&local, &remote);
        let mut host = QuorumCommitTestHost {
            unverified_leader: true,
            ..QuorumCommitTestHost::default()
        };
        let error = read_cluster_kv_authoritative_snapshot_with_host(
            &mut state,
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_millis(10),
            },
            &mut host,
        )
        .expect_err("authoritative read must fail without verified leadership/quorum");
        assert!(matches!(error, QuorumCommitTestError::ReadOnly(_)));
        assert!(host.appended.is_none());
        assert_eq!(host.rejected_requests.len(), 1);
        assert_eq!(host.released_for_quorum, 1);
    }

    #[test]
    fn local_leadership_rejects_caller_state_from_a_stale_term() {
        let root = sinomo_testdir::TestDir::new("sinomo-kv-stale-caller-term");
        let paths = ClusterKvPaths::new(&root);
        let local = NodeId::from_legacy_named("node_kv_stale_term_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_stale_term_remote").expect("remote");
        let store = paths.raft_store();
        store
            .set_leader_compact(&local, 7)
            .expect("establish durable term-seven leader");
        let mut storage = ClusterKvRaftLocalCommandStorage::new(
            store,
            local.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let mut state = quorum_commit_test_state(&local, &remote);
        state.term = 6;

        assert!(
            !storage
                .local_is_leader(&state)
                .expect("stale leadership check"),
            "a caller fenced in term six cannot propose under durable term seven"
        );
        state.term = 7;
        assert!(
            storage
                .local_is_leader(&state)
                .expect("current leadership check"),
            "the exact durable term remains eligible"
        );
    }

    #[test]
    fn fresh_semantic_no_op_requires_quorum_and_preserves_pipelined_rejection() {
        let local = NodeId::from_legacy_named("node_kv_noop_quorum_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_noop_quorum_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Delete {
            key: "/kv/noop/missing".to_string(),
        }));
        let request_id = request.request_id.clone();
        let mut host = QuorumCommitTestHost {
            targets: vec![remote],
            ..QuorumCommitTestHost::default()
        };

        let error = commit_cluster_kv_raft_command_with_quorum(
            &mut state,
            request,
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_millis(10),
            },
            &mut host,
        )
        .expect_err("fresh semantic no-op must not bypass quorum");

        assert!(matches!(error, QuorumCommitTestError::ReadOnly(_)));
        assert_eq!(
            host.appended.as_ref().map(|entry| &entry.request_id),
            Some(&request_id)
        );
        assert!(host.committed_indices.is_empty());
        assert_eq!(host.unknown_requests, vec![request_id]);
        assert!(!host.discarded);
        assert!(host.preserved_and_stepped_down);
    }

    #[test]
    fn transaction_receipt_authority_rejects_inconsistent_coordinates_and_read_use() {
        let exact = KvAuthorityProof {
            term: 3,
            commit_index: 17,
            revision: KvRevision(9),
            basis: KvAuthorityBasis::ExactCommittedRequest,
        };
        let quorum = KvAuthorityProof {
            basis: KvAuthorityBasis::CurrentTermQuorum {
                voter_acks: 2,
                required_quorum: 2,
            },
            ..exact
        };
        validate_cluster_kv_txn_authority_proof(&exact, true, KvRevision(9)).unwrap();
        validate_cluster_kv_txn_authority_proof(&quorum, false, KvRevision(9)).unwrap();
        assert!(validate_cluster_kv_current_term_authority_proof(&exact).is_err());
        for (proof, replayed, revision) in [
            (exact, false, KvRevision(9)),
            (quorum, true, KvRevision(9)),
            (KvAuthorityProof { term: 0, ..exact }, true, KvRevision(9)),
            (
                KvAuthorityProof {
                    commit_index: 0,
                    ..exact
                },
                true,
                KvRevision(9),
            ),
            (exact, true, KvRevision(8)),
            (exact, true, KvRevision(10)),
            (
                KvAuthorityProof {
                    basis: KvAuthorityBasis::CurrentTermQuorum {
                        voter_acks: 1,
                        required_quorum: 2,
                    },
                    ..quorum
                },
                false,
                KvRevision(9),
            ),
            (
                KvAuthorityProof {
                    basis: KvAuthorityBasis::CurrentTermQuorum {
                        voter_acks: 0,
                        required_quorum: 0,
                    },
                    ..quorum
                },
                false,
                KvRevision(9),
            ),
        ] {
            assert!(
                validate_cluster_kv_txn_authority_proof(&proof, replayed, revision).is_err(),
                "invalid transaction proof: {proof:?}, replayed={replayed}, revision={revision:?}"
            );
        }
    }

    #[test]
    fn transaction_receipt_authority_accepts_native_durable_exact_replay_without_new_append() {
        // Actual single-voter quorum driver and on-disk WAL/receipt storage.
        // No remote-voter, transport-authentication or multi-node claim is made here.
        let root = temp_raft_root("sinomo-kv-txn-receipt-authority");
        let paths = ClusterKvPaths::new(&root);
        let local = NodeId::from_legacy_named("node_txn_receipt_authority").unwrap();
        let remote = NodeId::from_legacy_named("node_txn_receipt_unused").unwrap();
        let mut state = quorum_commit_test_state(&local, &remote);
        state.members.truncate(1);
        let request = KvTxnRequest::generated(KvTxn {
            compares: Vec::new(),
            success: vec![KvOp::Put {
                key: "/txn-receipt/committed".into(),
                value: b"value".to_vec(),
                lease_id: None,
            }],
            failure: Vec::new(),
        });
        let command = request.clone().into_command_request();
        let mut host = RacingCommitTestHost {
            kv_paths: paths.clone(),
            node_id: local.clone(),
            remote_targets: Vec::new(),
            storage: None,
            replication_entered: None,
            replication_release: None,
            session_released_before_fanout: false,
            status_lock_acquired: false,
            fanout_lock_acquired: false,
        };
        let options = ClusterKvRaftQuorumCommitOptions {
            timeout: Duration::from_secs(1),
        };
        let first = commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            command.clone(),
            options,
            &mut host,
        )
        .unwrap();
        let before = paths
            .raft_wal_paths(&local)
            .read_persisted_hard_state()
            .unwrap();
        let replay = commit_cluster_kv_raft_command_compact_with_quorum(
            &mut state,
            command.clone(),
            options,
            &mut host,
        )
        .unwrap();
        assert!(!first.replayed_committed_request);
        assert!(replay.replayed_committed_request);
        assert_eq!(replay.txn_response, first.txn_response);
        assert_eq!(
            replay.authority.basis,
            KvAuthorityBasis::ExactCommittedRequest
        );
        assert_eq!(replay.authority.commit_index, first.authority.commit_index);
        assert_eq!(
            paths
                .raft_wal_paths(&local)
                .read_persisted_hard_state()
                .unwrap(),
            before
        );
        let compact = ClusterKvTxnCompactCommitResult {
            request_id: request.request_id.clone(),
            submitted_command_digest: Some(command.digest().unwrap()),
            command_digest: command.digest().unwrap(),
            txn_response: replay.txn_response,
            authority: replay.authority,
            replayed_committed_request: replay.replayed_committed_request,
        };
        validate_cluster_kv_txn_compact_commit_response(&state, &request, &compact).unwrap();
        validate_cluster_kv_txn_authority_proof(
            &compact.authority,
            true,
            compact.txn_response.as_ref().unwrap().revision,
        )
        .unwrap();
        assert!(validate_cluster_kv_current_term_authority_proof(&compact.authority).is_err());
        let mut wrong_identity = compact.clone();
        wrong_identity.request_id = KvRequestId::generate();
        assert!(
            validate_cluster_kv_txn_compact_commit_response(&state, &request, &wrong_identity)
                .is_err()
        );
        let mut wrong_digest = compact;
        wrong_digest.submitted_command_digest = Some(KvCommandDigest([99; 32]));
        assert!(
            validate_cluster_kv_txn_compact_commit_response(&state, &request, &wrong_digest)
                .is_err()
        );
    }

    #[test]
    fn exact_committed_retry_replays_without_verified_leadership_or_new_log() {
        let local = NodeId::from_legacy_named("node_kv_retry_local").expect("local");
        let remote = NodeId::from_legacy_named("node_kv_retry_remote").expect("remote");
        let mut state = quorum_commit_test_state(&local, &remote);
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let snapshot = InProcessKvStore::new().snapshot().expect("snapshot");
        let record = KvCommittedRequestRecord {
            request_id: request.request_id.clone(),
            command_digest: request.digest().expect("digest"),
            term: 9,
            log_index: 42,
            revision: snapshot.revision,
            txn_response: None,
        };
        let mut host = QuorumCommitTestHost {
            unverified_leader: true,
            replayed: Some((snapshot.clone(), record.clone())),
            ..QuorumCommitTestHost::default()
        };

        let result = commit_cluster_kv_raft_command_with_quorum(
            &mut state,
            request,
            ClusterKvRaftQuorumCommitOptions {
                timeout: Duration::from_millis(10),
            },
            &mut host,
        )
        .expect("exact committed retry is an authoritative replay");

        assert!(result.replayed_committed_request);
        assert_eq!(result.snapshot, snapshot);
        assert_eq!(
            result.authority,
            KvAuthorityProof {
                term: record.term,
                commit_index: record.log_index,
                revision: record.revision,
                basis: KvAuthorityBasis::ExactCommittedRequest,
            }
        );
        assert!(host.appended.is_none());
        assert!(host.rejected_requests.is_empty());
        assert!(host.replicated_targets.is_empty());
    }

    #[test]
    fn learner_can_catch_up_from_snapshot() {
        let node_a = NodeId::from_legacy_named("node_a").expect("node");
        let node_b = NodeId::from_legacy_named("node_b").expect("node");
        let learner = NodeId::from_legacy_named("node_learner").expect("node");
        let mut cluster =
            InProcessRaftKvCluster::new(vec![node_a.clone(), node_b.clone()]).expect("cluster");
        cluster.put("/policy/a", b"allow".to_vec()).expect("put");
        let snapshot = cluster
            .store(&node_a)
            .expect("leader store")
            .snapshot()
            .expect("snapshot");

        cluster
            .add_learner_from_snapshot(learner.clone(), snapshot)
            .expect("learner");

        assert_eq!(
            cluster
                .store(&learner)
                .expect("learner store")
                .get("/policy/a")
                .expect("entry")
                .value,
            b"allow"
        );
    }

    #[test]
    fn raft_cluster_catches_up_partitioned_voter_from_committed_log() {
        let node_a = NodeId::from_legacy_named("node_a").expect("node");
        let node_b = NodeId::from_legacy_named("node_b").expect("node");
        let node_c = NodeId::from_legacy_named("node_c").expect("node");
        let mut cluster =
            InProcessRaftKvCluster::new(vec![node_a.clone(), node_b.clone(), node_c.clone()])
                .expect("cluster");

        cluster.set_node_online(&node_c, false).unwrap();
        cluster.put("/config/a", b"one".to_vec()).expect("put");
        assert!(
            cluster
                .store(&node_c)
                .expect("partitioned store")
                .get("/config/a")
                .is_none()
        );

        cluster.set_node_online(&node_c, true).unwrap();

        assert_eq!(
            cluster
                .store(&node_c)
                .expect("caught up store")
                .get("/config/a")
                .expect("entry")
                .value,
            b"one"
        );
        assert_eq!(
            cluster
                .hard_state(&node_c)
                .expect("hard state")
                .commit_index,
            cluster.commit_index()
        );
    }

    #[test]
    fn raft_cluster_partition_blocks_isolated_leader_and_recovers_after_majority_leader_change() {
        let node_a = NodeId::from_legacy_named("node_partition_a").expect("node");
        let node_b = NodeId::from_legacy_named("node_partition_b").expect("node");
        let node_c = NodeId::from_legacy_named("node_partition_c").expect("node");
        let mut cluster =
            InProcessRaftKvCluster::new(vec![node_a.clone(), node_b.clone(), node_c.clone()])
                .expect("cluster");
        cluster
            .put("/config/epoch", b"one".to_vec())
            .expect("initial put");

        cluster.set_node_online(&node_a, false).unwrap();
        let isolated_write = cluster.put("/config/minority", b"blocked".to_vec());
        assert!(matches!(
            isolated_write,
            Err(KvError::LeaderOffline { leader_id }) if leader_id == node_a
        ));

        cluster
            .transfer_leader(node_b.clone())
            .expect("majority leader transfer");
        cluster
            .put("/config/majority", b"committed".to_vec())
            .expect("majority write");
        assert!(
            cluster
                .store(&node_a)
                .expect("isolated old leader")
                .get("/config/majority")
                .is_none()
        );

        cluster.set_node_online(&node_a, true).unwrap();

        assert_eq!(
            cluster
                .store(&node_a)
                .expect("healed old leader")
                .get("/config/majority")
                .expect("caught up majority write")
                .value,
            b"committed"
        );
        assert_eq!(
            cluster
                .hard_state(&node_a)
                .expect("old leader hard state")
                .commit_index,
            cluster.commit_index()
        );
    }

    #[test]
    fn raft_cluster_autonomous_election_replaces_lost_leader_with_majority_quorum() {
        let node_a = NodeId::from_legacy_named("node_elect_a").expect("node");
        let node_b = NodeId::from_legacy_named("node_elect_b").expect("node");
        let node_c = NodeId::from_legacy_named("node_elect_c").expect("node");
        let mut cluster =
            InProcessRaftKvCluster::new(vec![node_a.clone(), node_b.clone(), node_c.clone()])
                .expect("cluster");
        cluster
            .put("/config/a", b"one".to_vec())
            .expect("initial write");

        cluster.set_node_online(&node_a, false).unwrap();

        assert!(
            cluster
                .elect_leader(node_b.clone())
                .expect("elect majority leader")
        );
        assert_eq!(cluster.leader_id(), &node_b);
        assert_eq!(
            cluster
                .hard_state(&node_b)
                .expect("new leader hard state")
                .leader_id
                .as_ref(),
            Some(&node_b)
        );
        cluster
            .put("/config/b", b"two".to_vec())
            .expect("write through elected leader");
        assert!(
            cluster
                .store(&node_a)
                .expect("offline old leader")
                .get("/config/b")
                .is_none()
        );

        cluster.set_node_online(&node_a, true).unwrap();

        assert_eq!(
            cluster
                .store(&node_a)
                .expect("healed old leader")
                .get("/config/b")
                .expect("caught up write")
                .value,
            b"two"
        );
    }

    #[test]
    fn raft_cluster_autonomous_election_fails_without_majority() {
        let node_a = NodeId::from_legacy_named("node_elect_fail_a").expect("node");
        let node_b = NodeId::from_legacy_named("node_elect_fail_b").expect("node");
        let node_c = NodeId::from_legacy_named("node_elect_fail_c").expect("node");
        let mut cluster =
            InProcessRaftKvCluster::new(vec![node_a.clone(), node_b.clone(), node_c.clone()])
                .expect("cluster");
        cluster.set_node_online(&node_a, false).unwrap();
        cluster.set_node_online(&node_c, false).unwrap();

        assert!(
            !cluster
                .elect_leader(node_b.clone())
                .expect("minority election")
        );
        assert_ne!(cluster.leader_id(), &node_b);
        assert!(matches!(
            cluster.put("/config/blocked", b"blocked".to_vec()),
            Err(KvError::LeaderOffline { .. })
        ));
    }

    #[derive(Clone, Copy)]
    enum RetryElectionRemoteRound {
        Reject,
        Grant,
        Unavailable,
    }

    struct RetryElectionHost {
        current_term: u64,
        remote_rounds: std::collections::VecDeque<RetryElectionRemoteRound>,
        local_vote_terms: Vec<u64>,
        remote_calls: usize,
        leader_terms: Vec<u64>,
    }

    impl RetryElectionHost {
        fn new(remote_rounds: impl IntoIterator<Item = RetryElectionRemoteRound>) -> Self {
            Self {
                current_term: 1,
                remote_rounds: remote_rounds.into_iter().collect(),
                local_vote_terms: Vec::new(),
                remote_calls: 0,
                leader_terms: Vec::new(),
            }
        }

        fn local_metadata(&self) -> ClusterKvRaftLocalVoteMetadata {
            ClusterKvRaftLocalVoteMetadata {
                writer_protocol: Default::default(),
                current_term: self.current_term,
                last_log_index: 0,
                last_log_term: 0,
            }
        }

        fn apply_vote(&mut self, vote: RaftRequestVoteRequest) -> RaftRequestVoteResponse {
            self.current_term = self.current_term.max(vote.term);
            self.local_vote_terms.push(vote.term);
            RaftRequestVoteResponse {
                term: self.current_term,
                vote_granted: true,
            }
        }

        fn remote_votes(
            &mut self,
            voter_ids: Vec<NodeId>,
            vote: &RaftRequestVoteRequest,
        ) -> Vec<(NodeId, Result<RaftRequestVoteResponse, KvError>)> {
            self.remote_calls += 1;
            let voter_id = voter_ids.into_iter().next().expect("remote voter");
            let round = self
                .remote_rounds
                .pop_front()
                .unwrap_or(RetryElectionRemoteRound::Unavailable);
            let response = match round {
                RetryElectionRemoteRound::Reject => Ok(RaftRequestVoteResponse {
                    term: vote.term,
                    vote_granted: false,
                }),
                RetryElectionRemoteRound::Grant => Ok(RaftRequestVoteResponse {
                    term: vote.term,
                    vote_granted: true,
                }),
                RetryElectionRemoteRound::Unavailable => Err(KvError::Busy {
                    path: "scripted unavailable voter".to_string(),
                }),
            };
            vec![(voter_id, response)]
        }
    }

    impl ClusterKvRaftLeaderElectionHost for RetryElectionHost {
        type Error = KvError;

        fn kv_error(error: KvError) -> Self::Error {
            error
        }

        fn local_vote_metadata(&mut self) -> Result<ClusterKvRaftLocalVoteMetadata, Self::Error> {
            Ok(self.local_metadata())
        }

        fn apply_local_vote(
            &mut self,
            vote: RaftRequestVoteRequest,
        ) -> Result<RaftRequestVoteResponse, Self::Error> {
            Ok(self.apply_vote(vote))
        }

        fn request_remote_votes(
            &mut self,
            voter_ids: Vec<NodeId>,
            vote: &RaftRequestVoteRequest,
            _required_grants: usize,
        ) -> Result<Vec<(NodeId, Result<RaftRequestVoteResponse, Self::Error>)>, Self::Error>
        {
            Ok(self.remote_votes(voter_ids, vote))
        }

        fn observe_raft_term(&mut self, term: u64) -> Result<(), Self::Error> {
            self.current_term = self.current_term.max(term);
            Ok(())
        }

        fn set_raft_leader(&mut self, term: u64) -> Result<(), Self::Error> {
            self.leader_terms.push(term);
            Ok(())
        }
    }

    impl ClusterKvRaftLeaderElectionAsyncHost for RetryElectionHost {
        type Error = KvError;

        fn kv_error(error: KvError) -> Self::Error {
            error
        }

        fn begin_election_attempt_async<'a>(
            &'a mut self,
        ) -> ClusterKvRaftQuorumFuture<'a, Option<bool>, Self::Error> {
            Box::pin(async { Ok(None) })
        }

        fn local_vote_metadata_async<'a>(
            &'a mut self,
        ) -> ClusterKvRaftQuorumFuture<'a, ClusterKvRaftLocalVoteMetadata, Self::Error> {
            Box::pin(async move { Ok(self.local_metadata()) })
        }

        fn apply_local_vote_async<'a>(
            &'a mut self,
            vote: RaftRequestVoteRequest,
        ) -> ClusterKvRaftQuorumFuture<'a, RaftRequestVoteResponse, Self::Error> {
            Box::pin(async move { Ok(self.apply_vote(vote)) })
        }

        fn request_remote_votes_async<'a>(
            &'a mut self,
            voter_ids: Vec<NodeId>,
            vote: &'a RaftRequestVoteRequest,
            _required_grants: usize,
        ) -> ClusterKvRaftQuorumFuture<
            'a,
            Vec<(NodeId, Result<RaftRequestVoteResponse, Self::Error>)>,
            Self::Error,
        > {
            Box::pin(async move { Ok(self.remote_votes(voter_ids, vote)) })
        }

        fn observe_raft_term_async<'a>(
            &'a mut self,
            term: u64,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                self.current_term = self.current_term.max(term);
                Ok(())
            })
        }

        fn set_raft_leader_async<'a>(
            &'a mut self,
            term: u64,
        ) -> ClusterKvRaftQuorumFuture<'a, (), Self::Error> {
            Box::pin(async move {
                self.leader_terms.push(term);
                Ok(())
            })
        }
    }

    fn retry_election_nodes() -> (NodeId, NodeId, NodeId) {
        (
            NodeId::from_legacy_named("node_kv_retry_election_local").expect("local"),
            NodeId::from_legacy_named("node_kv_retry_election_peer_a").expect("peer a"),
            NodeId::from_legacy_named("node_kv_retry_election_peer_b").expect("peer b"),
        )
    }

    #[test]
    fn cluster_kv_raft_election_retries_same_term_rejection_sync_and_async() {
        let (local, peer_a, peer_b) = retry_election_nodes();
        let expected_first_term = 1 + CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP;
        let expected_second_term = expected_first_term + CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP;

        let mut sync_host = RetryElectionHost::new([
            RetryElectionRemoteRound::Reject,
            RetryElectionRemoteRound::Grant,
        ]);
        assert!(
            elect_cluster_kv_raft_leader_with_host(
                &local,
                vec![local.clone(), peer_a.clone(), peer_b.clone()],
                vec![peer_a.clone(), peer_b.clone()],
                ClusterKvRaftLeaderElectionOptions { max_attempts: 3 },
                &mut sync_host,
            )
            .expect("sync contested election")
        );
        assert_eq!(
            sync_host.local_vote_terms,
            vec![expected_first_term, expected_second_term]
        );
        assert_eq!(sync_host.remote_calls, 2);
        assert_eq!(sync_host.leader_terms, vec![expected_second_term]);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let mut async_host = RetryElectionHost::new([
            RetryElectionRemoteRound::Reject,
            RetryElectionRemoteRound::Grant,
        ]);
        assert!(
            runtime
                .block_on(elect_cluster_kv_raft_leader_async_with_host(
                    &local,
                    vec![local.clone(), peer_a.clone(), peer_b.clone()],
                    vec![peer_a, peer_b],
                    ClusterKvRaftLeaderElectionOptions { max_attempts: 3 },
                    &mut async_host,
                ))
                .expect("async contested election")
        );
        assert_eq!(
            async_host.local_vote_terms,
            vec![expected_first_term, expected_second_term]
        );
        assert_eq!(async_host.remote_calls, 2);
        assert_eq!(async_host.leader_terms, vec![expected_second_term]);
    }

    #[test]
    fn cluster_kv_raft_election_does_not_retry_transport_only_outage_sync_and_async() {
        let (local, peer_a, peer_b) = retry_election_nodes();
        let expected_term = 1 + CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP;

        let mut sync_host = RetryElectionHost::new([RetryElectionRemoteRound::Unavailable]);
        assert!(
            !elect_cluster_kv_raft_leader_with_host(
                &local,
                vec![local.clone(), peer_a.clone(), peer_b.clone()],
                vec![peer_a.clone(), peer_b.clone()],
                ClusterKvRaftLeaderElectionOptions { max_attempts: 3 },
                &mut sync_host,
            )
            .expect("sync unavailable election")
        );
        assert_eq!(sync_host.local_vote_terms, vec![expected_term]);
        assert_eq!(sync_host.remote_calls, 1);
        assert!(sync_host.leader_terms.is_empty());

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let mut async_host = RetryElectionHost::new([RetryElectionRemoteRound::Unavailable]);
        assert!(
            !runtime
                .block_on(elect_cluster_kv_raft_leader_async_with_host(
                    &local,
                    vec![local.clone(), peer_a.clone(), peer_b.clone()],
                    vec![peer_a, peer_b],
                    ClusterKvRaftLeaderElectionOptions { max_attempts: 3 },
                    &mut async_host,
                ))
                .expect("async unavailable election")
        );
        assert_eq!(async_host.local_vote_terms, vec![expected_term]);
        assert_eq!(async_host.remote_calls, 1);
        assert!(async_host.leader_terms.is_empty());
    }

    #[test]
    fn cluster_kv_raft_leader_election_driver_sets_leader_after_remote_quorum() {
        struct RecordingElectionHost {
            sent_votes: Vec<(NodeId, u64)>,
            observed_terms: Vec<u64>,
            leader_terms: Vec<u64>,
        }

        impl ClusterKvRaftLeaderElectionHost for RecordingElectionHost {
            type Error = KvError;

            fn kv_error(error: KvError) -> Self::Error {
                error
            }

            fn local_vote_metadata(
                &mut self,
            ) -> Result<ClusterKvRaftLocalVoteMetadata, Self::Error> {
                Ok(ClusterKvRaftLocalVoteMetadata {
                    writer_protocol: Default::default(),
                    current_term: 1,
                    last_log_index: 7,
                    last_log_term: 1,
                })
            }

            fn apply_local_vote(
                &mut self,
                vote: RaftRequestVoteRequest,
            ) -> Result<RaftRequestVoteResponse, Self::Error> {
                Ok(RaftRequestVoteResponse {
                    term: vote.term,
                    vote_granted: true,
                })
            }

            fn request_remote_votes(
                &mut self,
                voter_ids: Vec<NodeId>,
                vote: &RaftRequestVoteRequest,
                required_grants: usize,
            ) -> Result<Vec<(NodeId, Result<RaftRequestVoteResponse, Self::Error>)>, Self::Error>
            {
                Ok(voter_ids
                    .into_iter()
                    .take(required_grants)
                    .map(|voter_id| {
                        self.sent_votes.push((voter_id.clone(), vote.term));
                        (
                            voter_id,
                            Ok(RaftRequestVoteResponse {
                                term: vote.term,
                                vote_granted: true,
                            }),
                        )
                    })
                    .collect())
            }

            fn observe_raft_term(&mut self, term: u64) -> Result<(), Self::Error> {
                self.observed_terms.push(term);
                Ok(())
            }

            fn set_raft_leader(&mut self, term: u64) -> Result<(), Self::Error> {
                self.leader_terms.push(term);
                Ok(())
            }
        }

        let local_node_id = NodeId::from_legacy_named("node_kv_election_local").expect("node");
        let peer_a = NodeId::from_legacy_named("node_kv_election_peer_a").expect("node");
        let peer_b = NodeId::from_legacy_named("node_kv_election_peer_b").expect("node");
        let mut host = RecordingElectionHost {
            sent_votes: Vec::new(),
            observed_terms: Vec::new(),
            leader_terms: Vec::new(),
        };

        let elected = elect_cluster_kv_raft_leader_with_host(
            &local_node_id,
            vec![local_node_id.clone(), peer_a.clone(), peer_b.clone()],
            vec![peer_a.clone(), peer_b],
            ClusterKvRaftLeaderElectionOptions { max_attempts: 1 },
            &mut host,
        )
        .expect("election");

        assert!(elected);
        let expected_term = 1 + CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP;
        assert_eq!(host.sent_votes, vec![(peer_a, expected_term)]);
        assert!(host.observed_terms.is_empty());
        assert_eq!(host.leader_terms, vec![expected_term]);
    }

    #[test]
    fn cluster_kv_raft_election_persists_completed_higher_term_before_quorum_result() {
        struct HigherTermElectionHost {
            observed_terms: Vec<u64>,
            leader_terms: Vec<u64>,
        }

        impl ClusterKvRaftLeaderElectionHost for HigherTermElectionHost {
            type Error = KvError;

            fn kv_error(error: KvError) -> Self::Error {
                error
            }

            fn local_vote_metadata(
                &mut self,
            ) -> Result<ClusterKvRaftLocalVoteMetadata, Self::Error> {
                Ok(ClusterKvRaftLocalVoteMetadata {
                    writer_protocol: Default::default(),
                    current_term: 1,
                    last_log_index: 0,
                    last_log_term: 0,
                })
            }

            fn apply_local_vote(
                &mut self,
                vote: RaftRequestVoteRequest,
            ) -> Result<RaftRequestVoteResponse, Self::Error> {
                Ok(RaftRequestVoteResponse {
                    term: vote.term,
                    vote_granted: true,
                })
            }

            fn request_remote_votes(
                &mut self,
                voter_ids: Vec<NodeId>,
                vote: &RaftRequestVoteRequest,
                _required_grants: usize,
            ) -> Result<Vec<(NodeId, Result<RaftRequestVoteResponse, Self::Error>)>, Self::Error>
            {
                Ok(vec![
                    (
                        voter_ids[0].clone(),
                        Ok(RaftRequestVoteResponse {
                            term: vote.term,
                            vote_granted: true,
                        }),
                    ),
                    (
                        voter_ids[1].clone(),
                        Ok(RaftRequestVoteResponse {
                            term: vote.term.saturating_add(4),
                            vote_granted: false,
                        }),
                    ),
                ])
            }

            fn observe_raft_term(&mut self, term: u64) -> Result<(), Self::Error> {
                self.observed_terms.push(term);
                Ok(())
            }

            fn set_raft_leader(&mut self, term: u64) -> Result<(), Self::Error> {
                self.leader_terms.push(term);
                Ok(())
            }
        }

        let local = NodeId::from_legacy_named("node_kv_higher_term_local").expect("local");
        let peer_a = NodeId::from_legacy_named("node_kv_higher_term_a").expect("peer a");
        let peer_b = NodeId::from_legacy_named("node_kv_higher_term_b").expect("peer b");
        let mut host = HigherTermElectionHost {
            observed_terms: Vec::new(),
            leader_terms: Vec::new(),
        };

        assert!(
            !elect_cluster_kv_raft_leader_with_host(
                &local,
                vec![local.clone(), peer_a.clone(), peer_b.clone()],
                vec![peer_a, peer_b],
                ClusterKvRaftLeaderElectionOptions { max_attempts: 1 },
                &mut host,
            )
            .expect("higher-term election")
        );
        assert_eq!(
            host.observed_terms,
            vec![1 + CLUSTER_KV_RAFT_LEADER_ELECTION_TERM_BUMP + 4]
        );
        assert!(
            host.leader_terms.is_empty(),
            "a completed higher-term response must fence leader publication"
        );
    }

    #[test]
    fn raft_votes_require_current_candidate_log() {
        let voter = NodeId::from_legacy_named("node_voter").expect("node");
        let stale = NodeId::from_legacy_named("node_stale").expect("node");
        let current = NodeId::from_legacy_named("node_current").expect("node");
        let mut cluster = InProcessRaftKvCluster::new(vec![voter.clone()]).expect("cluster");
        cluster.put("/config/a", b"one".to_vec()).expect("put");

        let rejected = cluster
            .request_vote(
                &voter,
                RaftRequestVoteRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    candidate_id: stale,
                    last_log_index: 0,
                    last_log_term: 0,
                },
            )
            .expect("vote response");
        assert!(!rejected.vote_granted);

        let granted = cluster
            .request_vote(
                &voter,
                RaftRequestVoteRequest {
                    writer_protocol: Default::default(),
                    term: 3,
                    candidate_id: current,
                    last_log_index: 1,
                    last_log_term: 1,
                },
            )
            .expect("vote response");
        assert!(granted.vote_granted);
    }

    #[test]
    fn durable_raft_node_replays_wal_and_snapshot() {
        let root = temp_raft_root("sinomo-kv-wal");
        let node_id = NodeId::from_legacy_named("node_wal").expect("node");
        let paths = KvWalPaths::new(&root);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            let first = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/a".to_string(),
                        value: b"one".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append first");
            node.commit_to(first.index).expect("commit first");
            let snapshot = node.save_snapshot().expect("snapshot");
            assert_eq!(snapshot.kv.revision, KvRevision(1));
            let second = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/b".to_string(),
                        value: b"two".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append second");
            node.commit_to(second.index).expect("commit second");
        }

        let node = DurableRaftKvNode::open(node_id, paths).expect("reopen");

        assert_eq!(node.store().revision(), KvRevision(2));
        assert_eq!(node.store().get("/config/a").expect("a").value, b"one");
        assert_eq!(node.store().get("/config/b").expect("b").value, b"two");
        assert_eq!(node.hard_state().commit_index, 2);
    }

    #[test]
    fn durable_raft_node_reuses_resident_indexed_state_across_opens() {
        let root = temp_raft_root("sinomo-kv-resident-raft-reuse");
        let node_id = NodeId::from_legacy_named("node_resident_raft_reuse").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        {
            let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
            let entry = storage
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/resident/value".to_string(),
                    value: b"retained".to_vec(),
                    lease_id: None,
                })))
                .expect("append");
            storage
                .commit_index_with_events(entry.index)
                .expect("commit");
        }
        assert_eq!(
            resident_raft_open_counts_for_test(&wal_paths.root),
            (1, 1),
            "the request ledger is written without resident ownership, then the same indexed node is checked out once for WAL append"
        );

        for expected_warm_opens in 1..=3 {
            let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
            assert_eq!(
                storage
                    .read_index_entry("/resident/value")
                    .expect("resident point read")
                    .expect("resident value")
                    .value,
                b"retained"
            );
            drop(storage);
            assert_eq!(
                resident_raft_open_counts_for_test(&wal_paths.root),
                (1, expected_warm_opens + 1)
            );
        }
    }

    #[test]
    fn resident_raft_node_invalidates_after_durable_state_replacement() {
        let root = temp_raft_root("sinomo-kv-resident-raft-invalidation");
        let node_id = NodeId::from_legacy_named("node_resident_raft_invalidation").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        storage.read_index_state().expect("cold resident open");
        drop(storage);
        let mut replacement = wal_paths
            .read_persisted_hard_state()
            .expect("read persisted hard state");
        replacement.current_term = 9;
        replacement.voted_for = None;
        replacement.leader_id = None;
        wal_paths
            .write_persisted_hard_state(&replacement)
            .expect("replace hard state outside resident owner");

        let mut reopened = paths.local_raft_command_storage(node_id, |_| false);
        assert_eq!(
            reopened
                .read_index_state()
                .expect("reopened state")
                .current_term,
            9
        );
        assert_eq!(
            resident_raft_open_counts_for_test(&wal_paths.root),
            (2, 0),
            "external durable-state replacement must invalidate the resident node and force a cold replay"
        );
    }

    #[test]
    fn resident_persistence_error_evicts_state_before_reopen() {
        let root = temp_raft_root("sinomo-kv-resident-persistence-error");
        let node_id = NodeId::from_legacy_named("node_resident_persistence_error").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        storage.read_index_state().expect("cold resident open");
        std::fs::create_dir_all(&wal_paths.wal).expect("replace absent WAL with directory");
        assert!(
            storage
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/resident/must-not-cache".to_string(),
                    value: b"value".to_vec(),
                    lease_id: None,
                })))
                .is_err()
        );
        drop(storage);
        std::fs::remove_dir(&wal_paths.wal).expect("remove WAL failure fixture");

        let mut reopened = paths.local_raft_command_storage(node_id, |_| false);
        let state = reopened
            .read_index_state()
            .expect("cold reopen after failure");
        assert_eq!(state.applied_index, 0);
        assert!(
            reopened
                .read_index_entry("/resident/must-not-cache")
                .expect("read after failure")
                .is_none()
        );
        // The failed append first reuses the indexed node retained by the
        // preceding read. The WAL persistence error then evicts that resident
        // state, so the final read must perform the second cold restore rather
        // than reusing the failed writer's node.
        assert_eq!(resident_raft_open_counts_for_test(&wal_paths.root), (2, 1));
    }

    #[test]
    fn resident_node_is_not_checked_in_during_panic_unwind() {
        let root = temp_raft_root("sinomo-kv-resident-panic-eviction");
        let node_id = NodeId::from_legacy_named("node_resident_panic_eviction").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        let unwind_paths = paths.clone();
        let unwind_node_id = node_id.clone();
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let mut storage = unwind_paths.local_raft_command_storage(unwind_node_id, |_| false);
            storage.read_index_state().expect("cold resident open");
            panic!("resident node unwind fixture");
        }));
        assert!(unwind.is_err());

        let mut reopened = paths.local_raft_command_storage(node_id, |_| false);
        reopened
            .read_index_state()
            .expect("cold reopen after unwind");
        assert_eq!(resident_raft_open_counts_for_test(&wal_paths.root), (2, 0));
    }

    #[test]
    fn local_command_storage_exposes_coherent_indexed_read_state() {
        let root = temp_raft_root("sinomo-kv-resident-read-index");
        let node_id = NodeId::from_legacy_named("node_resident_read_index").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let entry = storage
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/read-index/value".to_string(),
                value: b"indexed".to_vec(),
                lease_id: None,
            })))
            .expect("append");
        storage
            .commit_index_with_events(entry.index)
            .expect("commit");

        let state = storage.read_index_state().expect("read-index state");
        assert_eq!(state.current_term, 1);
        assert_eq!(state.leader_id.as_ref(), Some(&node_id));
        assert_eq!(state.commit_index, entry.index);
        assert_eq!(state.commit_term, Some(1));
        assert_eq!(state.applied_index, entry.index);
        assert_eq!(state.revision, KvRevision(1));
        assert!(state.has_current_term_commit);
        assert_eq!(
            storage
                .read_index_entry("/read-index/value")
                .expect("point read")
                .expect("point value")
                .value,
            b"indexed"
        );
        assert_eq!(
            storage
                .read_index_prefix("/read-index/")
                .expect("prefix read")
                .len(),
            1
        );
    }

    #[test]
    fn strict_resident_local_entry_never_opens_or_replays_on_miss_or_checkout() {
        let root = temp_raft_root("sinomo-kv-strict-resident-local-entry");
        let node_id = NodeId::from_legacy_named("node_strict_resident_local_entry").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/resident/strict".to_string(),
                        value: b"exact".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed value");
            node.commit_to(entry.index).expect("commit seed value");
        }
        assert!(!registered_resident_raft_node_exists(&wal_paths));
        reset_nonresident_raft_open_count_for_test(&wal_paths.root);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        assert!(matches!(
            read_cluster_kv_resident_local_entry(&paths, &node_id, "/resident/strict"),
            Err(KvError::Busy { .. })
        ));
        assert_eq!(nonresident_raft_open_count_for_test(&wal_paths.root), 0);
        assert_eq!(resident_raft_open_counts_for_test(&wal_paths.root), (0, 0));

        {
            let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
            storage.read_index_state().expect("warm resident node");
        }
        reset_nonresident_raft_open_count_for_test(&wal_paths.root);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);
        let hit = read_cluster_kv_resident_local_entry(&paths, &node_id, "/resident/strict")
            .expect("strict resident hit");
        assert_eq!(hit.value.expect("exact entry").value, b"exact");
        assert_eq!(nonresident_raft_open_count_for_test(&wal_paths.root), 0);
        assert_eq!(resident_raft_open_counts_for_test(&wal_paths.root), (0, 0));

        let mut writer = paths.local_raft_command_storage(node_id.clone(), |_| false);
        writer
            .read_index_state()
            .expect("check out resident writer");
        reset_nonresident_raft_open_count_for_test(&wal_paths.root);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);
        assert!(matches!(
            read_cluster_kv_resident_local_entry(&paths, &node_id, "/resident/strict"),
            Err(KvError::Busy { .. })
        ));
        assert_eq!(nonresident_raft_open_count_for_test(&wal_paths.root), 0);
        assert_eq!(resident_raft_open_counts_for_test(&wal_paths.root), (0, 0));
        drop(writer);
    }

    #[test]
    fn resident_local_point_read_does_not_wait_for_checked_out_writer() {
        let root = temp_raft_root("sinomo-kv-resident-read-concurrency");
        let node_id = NodeId::from_legacy_named("node_resident_read_concurrency").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        {
            let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
            let entry = storage
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/resident/concurrent".to_string(),
                    value: b"committed".to_vec(),
                    lease_id: None,
                })))
                .expect("append seed");
            storage
                .commit_index_with_events(entry.index)
                .expect("commit seed");
        }

        let mut writer = paths.local_raft_command_storage(node_id.clone(), |_| false);
        writer
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/resident/uncommitted".to_string(),
                value: b"not-visible".to_vec(),
                lease_id: None,
            })))
            .expect("hold resident writer checkout");

        let read_paths = paths.clone();
        let read_node_id = node_id.clone();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            result_tx
                .send(read_cluster_kv_local_entry(
                    &read_paths,
                    &read_node_id,
                    "/resident/concurrent",
                ))
                .expect("send local read");
        });
        let read = result_rx
            .recv_timeout(Duration::from_millis(100))
            .expect("resident local read must not wait for writer")
            .expect("local read");
        assert_eq!(read.value.expect("committed value").value, b"committed");
        reader.join().expect("join local reader");
        drop(writer);
    }

    #[test]
    fn read_only_point_reads_seed_indexed_view_after_one_cold_replay() {
        let root = temp_raft_root("sinomo-kv-read-only-index-seed");
        let node_id = NodeId::from_legacy_named("node_read_only_index_seed").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable raft node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/read-only/value".to_string(),
                        value: b"indexed".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed value");
            node.commit_to(entry.index).expect("commit seed value");
        }
        assert!(!registered_resident_raft_node_exists(&wal_paths));
        reset_nonresident_raft_open_count_for_test(&wal_paths.root);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        for _ in 0..2 {
            let read = read_cluster_kv_local_entry(&paths, &node_id, "/read-only/value")
                .expect("public local point read");
            assert_eq!(read.value.expect("seed value").value, b"indexed");
        }
        assert!(registered_resident_raft_node_exists(&wal_paths));
        assert_eq!(
            nonresident_raft_open_count_for_test(&wal_paths.root),
            1,
            "the first read should cold-replay and seed the read view; the second must be indexed"
        );
        assert_eq!(
            resident_raft_open_counts_for_test(&wal_paths.root),
            (0, 0),
            "read-only calls must not construct a second resident full-store copy"
        );
        assert!(
            !cached_resident_raft_node_exists_for_test(&wal_paths),
            "read-only calls may register coordination state but must not retain a writer or flock"
        );
    }

    #[test]
    fn resident_writer_evicts_redundant_immutable_full_view() {
        let root = temp_raft_root("sinomo-kv-read-before-resident-write");
        let node_id = NodeId::from_legacy_named("node_read_before_resident_write").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/read-before-write/value".to_string(),
                        value: b"value".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed");
            node.commit_to(entry.index).expect("commit seed");
        }

        read_cluster_kv_local_entry(&paths, &node_id, "/read-before-write/value")
            .expect("seed immutable read view");
        assert!(
            raft_view_cache()
                .lock()
                .expect("raft view cache")
                .contains_key(&wal_paths.root)
        );

        let mut storage = paths.local_raft_command_storage(node_id, |_| false);
        storage.read_index_state().expect("open resident writer");
        assert!(
            !raft_view_cache()
                .lock()
                .expect("raft view cache")
                .contains_key(&wal_paths.root),
            "the resident indexed store must replace, not duplicate, the immutable full view"
        );
    }

    #[test]
    fn standalone_snapshot_reads_release_flock_for_nonresident_writer() {
        let root = temp_raft_root("sinomo-kv-read-only-snapshot-flock");
        let node_id = NodeId::from_legacy_named("node_read_only_snapshot_flock").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable raft node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/read-only/snapshot".to_string(),
                        value: b"visible".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed value");
            node.commit_to(entry.index).expect("commit seed value");
        }

        for _ in 0..2 {
            let read = read_cluster_kv_local_snapshot(&paths, &node_id)
                .expect("standalone local snapshot");
            assert_eq!(
                read.value
                    .get("/read-only/snapshot")
                    .expect("snapshot value")
                    .value,
                b"visible"
            );
        }
        assert!(!cached_resident_raft_node_exists_for_test(&wal_paths));

        let started = Instant::now();
        let writer = DurableRaftKvNode::open(node_id, wal_paths)
            .expect("nonresident writer must acquire the released flock");
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "read-only snapshot calls must not leave a permanent resident flock owner"
        );
        drop(writer);
    }

    #[test]
    fn cold_indexed_read_releases_flock_for_cross_process_writer() {
        let root = temp_raft_root("sinomo-kv-cold-read-cross-process-flock");
        let node_id =
            NodeId::from_legacy_named("node_cold_read_cross_process_flock").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable raft node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/cross-process/before".to_string(),
                        value: b"before".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed");
            node.commit_to(entry.index).expect("commit seed");
        }

        assert_eq!(
            read_cluster_kv_local_entry(&paths, &node_id, "/cross-process/before")
                .expect("cold indexed read")
                .value
                .expect("seed value")
                .value,
            b"before"
        );
        assert!(!cached_resident_raft_node_exists_for_test(&wal_paths));

        let executable = std::env::current_exe().expect("current test executable");
        let started = Instant::now();
        let output = std::process::Command::new(executable)
            .args([
                "--ignored",
                "--exact",
                "tests::cold_indexed_read_cross_process_writer_helper",
                "--test-threads=1",
            ])
            .env("SINOMO_KV_COLD_READ_CROSS_PROCESS_ROOT", root.as_os_str())
            .output()
            .expect("run cross-process writer");
        let elapsed = started.elapsed();
        assert!(
            output.status.success(),
            "cross-process writer failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "cross-process writer waited {elapsed:?}; cold read retained the durable flock"
        );
        assert_eq!(
            read_cluster_kv_local_entry(&paths, &node_id, "/cross-process/after")
                .expect("reload after cross-process write")
                .value
                .expect("cross-process value")
                .value,
            b"after"
        );
    }

    #[test]
    #[ignore = "subprocess helper for cold_indexed_read_releases_flock_for_cross_process_writer"]
    fn cold_indexed_read_cross_process_writer_helper() {
        let Some(root) = std::env::var_os("SINOMO_KV_COLD_READ_CROSS_PROCESS_ROOT") else {
            return;
        };
        let node_id =
            NodeId::from_legacy_named("node_cold_read_cross_process_flock").expect("node");
        let paths = ClusterKvPaths::new(PathBuf::from(root));
        let wal_paths = paths.raft_wal_paths(&node_id);
        let mut node = DurableRaftKvNode::open(node_id, wal_paths)
            .expect("cross-process writer must acquire flock");
        let entry = node
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/cross-process/after".to_string(),
                    value: b"after".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append cross-process value");
        node.commit_to(entry.index)
            .expect("commit cross-process value");
    }

    #[test]
    fn concurrent_first_reads_share_one_cold_replay() {
        let root = temp_raft_root("sinomo-kv-concurrent-cold-read");
        let node_id = NodeId::from_legacy_named("node_concurrent_cold_read").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable raft node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/concurrent/first-read".to_string(),
                        value: b"shared".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed value");
            node.commit_to(entry.index).expect("commit seed value");
        }
        reset_nonresident_raft_open_count_for_test(&wal_paths.root);

        const READER_COUNT: usize = 24;
        let claimed = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        install_cluster_kv_cold_read_pause_for_test(
            wal_paths.root.clone(),
            claimed.clone(),
            resume.clone(),
        );
        let owner_paths = paths.clone();
        let owner_node_id = node_id.clone();
        let owner = std::thread::spawn(move || {
            read_cluster_kv_local_entry(&owner_paths, &owner_node_id, "/concurrent/first-read")
        });
        claimed.wait();

        let mut readers = Vec::new();
        for _ in 1..READER_COUNT {
            let paths = paths.clone();
            let node_id = node_id.clone();
            readers.push(std::thread::spawn(move || {
                read_cluster_kv_local_entry_with_deadline(
                    &paths,
                    &node_id,
                    "/concurrent/first-read",
                    Instant::now() + Duration::from_secs(5),
                )
            }));
        }
        let waiter_deadline = Instant::now() + Duration::from_secs(1);
        while resident_raft_cold_read_waiter_count_for_test(&wal_paths) < READER_COUNT - 1 {
            assert!(
                Instant::now() < waiter_deadline,
                "cold-read herd did not join one owner"
            );
            std::thread::yield_now();
        }
        resume.wait();
        let owner_read = owner
            .join()
            .expect("join cold-read owner")
            .expect("concurrent first read owner");
        assert_eq!(owner_read.value.expect("seed value").value, b"shared");
        for reader in readers {
            let read = reader
                .join()
                .expect("join concurrent reader")
                .expect("concurrent first read");
            assert_eq!(read.value.expect("seed value").value, b"shared");
        }
        clear_cluster_kv_cold_read_pause_for_test(&wal_paths.root);
        assert_eq!(
            nonresident_raft_open_count_for_test(&wal_paths.root),
            1,
            "concurrent first reads must serialize the cold replay and recheck its immutable cache"
        );
        assert!(!cached_resident_raft_node_exists_for_test(&wal_paths));
    }

    #[test]
    fn stalled_cold_read_waiters_use_their_deadline_and_ordinary_reads_do_not_wait() {
        let root = temp_raft_root("sinomo-kv-cold-read-deadline");
        let node_id = NodeId::from_legacy_named("node_cold_read_deadline").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/cold/deadline".to_string(),
                        value: b"ready".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed");
            node.commit_to(entry.index).expect("commit seed");
        }

        let claimed = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        install_cluster_kv_cold_read_pause_for_test(
            wal_paths.root.clone(),
            claimed.clone(),
            resume.clone(),
        );
        let owner_paths = paths.clone();
        let owner_node = node_id.clone();
        let owner = std::thread::spawn(move || {
            read_cluster_kv_local_entry(&owner_paths, &owner_node, "/cold/deadline")
        });
        claimed.wait();

        let no_wait_started = Instant::now();
        let no_wait = read_cluster_kv_local_entry(&paths, &node_id, "/cold/deadline");
        let no_wait_elapsed = no_wait_started.elapsed();
        let deadline_started = Instant::now();
        let deadline = read_cluster_kv_local_entry_with_deadline(
            &paths,
            &node_id,
            "/cold/deadline",
            deadline_started + Duration::from_millis(60),
        );
        let deadline_elapsed = deadline_started.elapsed();

        resume.wait();
        let owner_read = owner.join().expect("join cold-read owner");
        clear_cluster_kv_cold_read_pause_for_test(&wal_paths.root);

        assert!(matches!(no_wait, Err(KvError::Busy { .. })));
        assert!(
            no_wait_elapsed < Duration::from_millis(20),
            "ordinary local read waited {no_wait_elapsed:?} behind cold hydration"
        );
        assert!(matches!(deadline, Err(KvError::Busy { .. })));
        assert!(
            deadline_elapsed >= Duration::from_millis(40)
                && deadline_elapsed < Duration::from_millis(300),
            "deadline waiter returned in {deadline_elapsed:?}, expected its 60ms caller budget"
        );
        assert_eq!(
            owner_read
                .expect("cold-read owner")
                .value
                .expect("seed value")
                .value,
            b"ready"
        );
    }

    #[test]
    fn cold_read_handoff_adopts_restored_node_for_waiting_writer() {
        let root = temp_raft_root("sinomo-kv-cold-read-writer-handoff");
        let node_id = NodeId::from_legacy_named("node_cold_read_writer_handoff").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable node");
            for (key, value) in [("/handoff/a", b"a".as_slice()), ("/handoff/b", b"b")] {
                let entry = node
                    .append_local_command(
                        1,
                        KvCommand::Op(KvOp::Put {
                            key: key.to_string(),
                            value: value.to_vec(),
                            lease_id: None,
                        }),
                    )
                    .expect("append seed");
                node.commit_to(entry.index).expect("commit seed");
            }
        }
        reset_nonresident_raft_open_count_for_test(&wal_paths.root);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        let opened = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        install_cluster_kv_cold_read_after_open_pause_for_test(
            wal_paths.root.clone(),
            opened.clone(),
            resume.clone(),
        );
        let reader_paths = paths.clone();
        let reader_node = node_id.clone();
        let reader = std::thread::spawn(move || {
            read_cluster_kv_local_entry(&reader_paths, &reader_node, "/handoff/a")
        });
        opened.wait();

        let writer_paths = paths.clone();
        let writer_node = node_id.clone();
        let (writer_tx, writer_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let mut storage = writer_paths.local_raft_command_storage(writer_node, |_| false);
            let before = storage.read_index_state().and_then(|_| {
                storage.read_index_entry("/handoff/b")?.ok_or_else(|| {
                    KvError::AuthorityUnavailable {
                        detail: "adopted store lost /handoff/b".to_string(),
                    }
                })
            });
            let result = before.and_then(|before| {
                let entry = storage.append_uncommitted(KvCommandRequest::generated(
                    KvCommand::Op(KvOp::Put {
                        key: "/handoff/writer".to_string(),
                        value: b"written".to_vec(),
                        lease_id: None,
                    }),
                ))?;
                storage.commit_index_with_events(entry.index)?;
                Ok(before)
            });
            writer_tx.send(result).expect("send writer result");
        });

        let preempt_deadline = Instant::now() + Duration::from_secs(1);
        while !resident_raft_cold_read_preempt_requested_for_test(&wal_paths) {
            assert!(
                Instant::now() < preempt_deadline,
                "writer did not preempt cold hydration"
            );
            std::thread::yield_now();
        }
        let release_started = Instant::now();
        resume.wait();
        let adopted = writer_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("writer must acquire adopted node without a five-second wait")
            .expect("writer result");
        writer.join().expect("join writer");
        let _reader_result = reader.join().expect("join preempted reader");
        clear_cluster_kv_cold_read_pause_for_test(&wal_paths.root);

        assert_eq!(adopted.value, b"b");
        assert!(
            release_started.elapsed() < Duration::from_millis(500),
            "writer handoff took {:?}",
            release_started.elapsed()
        );
        assert_eq!(
            nonresident_raft_open_count_for_test(&wal_paths.root),
            1,
            "the cold reader should perform the only durable replay"
        );
        assert_eq!(
            resident_raft_open_counts_for_test(&wal_paths.root),
            (0, 2),
            "the writer should check out the adopted indexed node for its read and again after the independent request-ledger write, without a second cold replay"
        );
        assert!(cached_resident_raft_node_exists_for_test(&wal_paths));
        assert!(evict_resident_raft_node_for_test(&wal_paths));
        let reopened_started = Instant::now();
        let reopened = DurableRaftKvNode::open(node_id, wal_paths)
            .expect("canonical owner eviction must release the only flock");
        assert_eq!(
            reopened
                .store()
                .get("/handoff/writer")
                .expect("writer value")
                .value,
            b"written"
        );
        assert!(reopened_started.elapsed() < Duration::from_millis(250));
    }

    #[test]
    fn cold_read_handoff_probe_fences_replaced_term_before_writer_ack() {
        let root = temp_raft_root("sinomo-kv-cold-read-handoff-term-fence");
        let node_id = NodeId::from_legacy_named("node_cold_read_handoff_term_fence").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 3)
            .expect("seed local leadership");

        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish initial higher term");
        let mut initial_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        initial_closer
            .observe_pending_higher_term(7)
            .expect("make initial term durable");
        drop(initial_closer);

        let seeded = store
            .open_node(&node_id)
            .expect("inspect durable log anchor");
        let anchor_index = seeded.hard_state().commit_index;
        let anchor_term = seeded.term_at(anchor_index).unwrap_or_default();
        drop(seeded);
        assert!(
            evict_resident_raft_node_for_test(&wal_paths),
            "the replacement must be restored by the cold reader"
        );
        evict_cached_raft_view(&wal_paths);

        let mut replacement = wal_paths
            .read_persisted_hard_state()
            .expect("read learned hard state");
        replacement.current_term = 3;
        replacement.voted_for = Some(node_id.clone());
        replacement.leader_id = Some(node_id.clone());
        wal_paths
            .write_persisted_hard_state(&replacement)
            .expect("install authorized lower-term hard state");
        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish before replacement acknowledgement");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("suppressed replacement floor"),
            None,
            "the cached term-7 watermark suppresses publication before B3 is opened"
        );

        let opened = Arc::new(std::sync::Barrier::new(2));
        let resume_open = Arc::new(std::sync::Barrier::new(2));
        install_cluster_kv_cold_read_after_open_pause_for_test(
            wal_paths.root.clone(),
            Arc::clone(&opened),
            Arc::clone(&resume_open),
        );
        let handoff_observed = Arc::new(std::sync::Barrier::new(2));
        let resume_handoff = Arc::new(std::sync::Barrier::new(2));
        install_resident_raft_after_handoff_pause_for_test(
            wal_paths.root.clone(),
            Arc::clone(&handoff_observed),
            Arc::clone(&resume_handoff),
        );

        let reader_paths = paths.clone();
        let reader_node = node_id.clone();
        let reader = std::thread::spawn(move || {
            read_cluster_kv_local_entry(&reader_paths, &reader_node, "/handoff/fence")
        });
        opened.wait();

        let writer_store = store.clone();
        let writer_node = node_id.clone();
        let (writer_tx, writer_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let mut storage =
                ClusterKvRaftLocalCommandStorage::new(writer_store, writer_node, |_| false);
            writer_tx
                .send(storage.read_index_state())
                .expect("send writer result");
        });
        let preempt_deadline = Instant::now() + Duration::from_secs(1);
        while !resident_raft_cold_read_preempt_requested_for_test(&wal_paths) {
            assert!(
                Instant::now() < preempt_deadline,
                "writer did not request the B3 cold-read handoff"
            );
            std::thread::yield_now();
        }

        resume_open.wait();
        handoff_observed.wait();
        let probe = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: 3,
            leader_id: node_id.clone(),
            prev_log_index: anchor_index,
            prev_log_term: anchor_term,
            entries: Vec::new(),
            leader_commit: anchor_index,
        };
        let probe_outcome = store.read_index_probe(&node_id, &probe);
        let restored_floor = store
            .pending_higher_term(&node_id)
            .expect("probe-restored floor");

        // Release all deterministic pauses before making assertions so a
        // failure cannot strand the reader or its waiting writer.
        resume_handoff.wait();
        let writer_result = writer_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("writer must finish after the handoff");
        writer.join().expect("join handoff writer");
        let _reader_result = reader.join().expect("join handoff reader");
        clear_resident_raft_after_handoff_pause_for_test(&wal_paths.root);
        clear_cluster_kv_cold_read_pause_for_test(&wal_paths.root);

        assert_eq!(
            probe_outcome.expect("resident ReadIndex probe"),
            ClusterKvRaftReadIndexProbeOutcome::NeedsDurable,
            "the B3 resident must not answer before durable-term acknowledgement"
        );
        assert_eq!(
            restored_floor,
            Some(7),
            "the resident probe must resurrect the suppressed term-7 floor"
        );
        assert!(matches!(
            writer_result,
            Err(KvError::AuthorityUnavailable { .. })
        ));

        let mut final_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        final_closer
            .observe_pending_higher_term(7)
            .expect("make replacement term durable");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("replacement floor cleared"),
            None
        );
    }

    #[test]
    fn timed_out_cold_read_preemptor_cannot_leave_a_ghost_resident_flock() {
        let root = temp_raft_root("sinomo-kv-cold-read-preempt-timeout");
        let node_id = NodeId::from_legacy_named("node_cold_read_preempt_timeout").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/handoff/timeout".to_string(),
                        value: b"visible".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed");
            node.commit_to(entry.index).expect("commit seed");
        }

        let opened = Arc::new(std::sync::Barrier::new(2));
        let resume_open = Arc::new(std::sync::Barrier::new(2));
        install_cluster_kv_cold_read_after_open_pause_for_test(
            wal_paths.root.clone(),
            Arc::clone(&opened),
            Arc::clone(&resume_open),
        );
        let reader_paths = paths.clone();
        let reader_node = node_id.clone();
        let reader = std::thread::spawn(move || {
            read_cluster_kv_local_entry(&reader_paths, &reader_node, "/handoff/timeout")
        });
        opened.wait();

        let writer_paths = wal_paths.clone();
        let writer_node = node_id.clone();
        let (writer_tx, writer_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let result = DurableRaftKvNode::open_resident_inner(
                writer_node,
                writer_paths,
                false,
                Duration::from_millis(250),
            )
            .map(drop);
            writer_tx.send(result).expect("send writer result");
        });
        let preempt_deadline = Instant::now() + Duration::from_secs(1);
        while !resident_raft_cold_read_preempt_requested_for_test(&wal_paths) {
            assert!(
                Instant::now() < preempt_deadline,
                "writer did not request cold-read preemption"
            );
            std::thread::yield_now();
        }

        // Move the deterministic pause to the narrow TOCTOU window after the
        // loader observed preemption but before it atomically rechecks the
        // front writer ticket.
        let handoff_observed = Arc::new(std::sync::Barrier::new(2));
        let resume_handoff = Arc::new(std::sync::Barrier::new(2));
        install_cluster_kv_cold_read_before_handoff_pause_for_test(
            wal_paths.root.clone(),
            Arc::clone(&handoff_observed),
            Arc::clone(&resume_handoff),
        );
        resume_open.wait();
        handoff_observed.wait();

        assert!(matches!(
            writer_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("writer reports its admission timeout"),
            Err(KvError::Busy { .. })
        ));
        writer.join().expect("join timed-out writer");
        assert!(
            !resident_raft_cold_read_preempt_requested_for_test(&wal_paths),
            "the final departed writer must clear stale preemption"
        );

        resume_handoff.wait();
        let read = reader
            .join()
            .expect("join cold reader")
            .expect("cold reader completes its immutable view");
        clear_cluster_kv_cold_read_pause_for_test(&wal_paths.root);
        assert_eq!(
            read.value.expect("seed value").value,
            b"visible",
            "timed-out handoff must fall back to the original read"
        );
        assert!(
            !cached_resident_raft_node_exists_for_test(&wal_paths),
            "a departed preemptor must not leave an unclaimed resident owner"
        );

        let reopen_started = Instant::now();
        drop(
            DurableRaftKvNode::open(node_id, wal_paths.clone())
                .expect("operation-scoped cold reader released its flock"),
        );
        assert!(
            reopen_started.elapsed() < Duration::from_millis(250),
            "ghost resident flock delayed the next durable opener by {:?}",
            reopen_started.elapsed()
        );
        assert!(evict_resident_raft_node_for_test(&wal_paths));
    }

    #[test]
    fn deadline_bound_observational_reads_never_start_cold_raft_replay() {
        let root = temp_raft_root("sinomo-kv-read-index-cold-deadline");
        let node_id = NodeId::from_legacy_named("node_read_index_cold_deadline").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("seed durable node");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/deadline/cold".to_string(),
                        value: b"durable".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append seed");
            node.commit_to(entry.index).expect("commit seed");
        }
        evict_cached_raft_view(&wal_paths);
        let _ = evict_resident_raft_node_for_test(&wal_paths);
        reset_nonresident_raft_open_attempts_for_test(&wal_paths.root);

        const READER_COUNT: usize = 16;
        let start = Arc::new(std::sync::Barrier::new(READER_COUNT + 1));
        let mut readers = Vec::new();
        for _ in 0..READER_COUNT {
            let start = start.clone();
            let paths = paths.clone();
            let node_id = node_id.clone();
            readers.push(std::thread::spawn(move || {
                start.wait();
                let started = Instant::now();
                let read = read_cluster_kv_local_entry_with_deadline(
                    &paths,
                    &node_id,
                    "/deadline/cold",
                    started + Duration::from_secs(1),
                );
                (read, started.elapsed())
            }));
        }
        start.wait();
        for reader in readers {
            let (local_read, elapsed) = reader.join().expect("join deadline-bound cold reader");
            assert!(matches!(local_read, Err(KvError::Busy { .. })));
            assert!(
                elapsed < Duration::from_millis(100),
                "deadline local-read herd member tried cold recovery for {elapsed:?}"
            );
        }
        assert_eq!(nonresident_raft_open_attempts_for_test(&wal_paths.root), 0);

        let mut read_index =
            ClusterKvRaftLocalCommandStorage::new_read_index_with_operation_deadline(
                paths.raft_store(),
                node_id.clone(),
                |_| false,
                Instant::now() + Duration::from_secs(1),
            );
        let started = Instant::now();
        assert!(matches!(
            read_index.read_index_state(),
            Err(KvError::Busy { .. })
        ));
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "deadline ReadIndex preparation tried cold recovery for {:?}",
            started.elapsed()
        );
        assert_eq!(
            nonresident_raft_open_attempts_for_test(&wal_paths.root),
            0,
            "observational authority storage must not replay snapshot or WAL"
        );

        // An unbounded safety/mutation session remains responsible for cold
        // recovery, after which observational ReadIndex can reuse it.
        let mut warm =
            ClusterKvRaftLocalCommandStorage::new(paths.raft_store(), node_id.clone(), |_| false);
        warm.read_index_state().expect("unbounded recovery");
        drop(warm);
        let mut read_index =
            ClusterKvRaftLocalCommandStorage::new_read_index_with_operation_deadline(
                paths.raft_store(),
                node_id,
                |_| false,
                Instant::now() + Duration::from_secs(1),
            );
        read_index
            .read_index_state()
            .expect("warm observational ReadIndex");
    }

    #[test]
    fn pending_higher_term_fences_resident_reads_proposals_and_elections_until_durable() {
        let root = temp_raft_root("sinomo-kv-pending-higher-term-fence");
        let node_id = NodeId::from_legacy_named("node_pending_higher_term_fence").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 3)
            .expect("seed local leadership");
        let seeded = store.open_node(&node_id).expect("inspect probe anchor");
        let probe = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: seeded.hard_state().current_term,
            leader_id: node_id.clone(),
            prev_log_index: seeded.hard_state().commit_index,
            prev_log_term: seeded
                .term_at(seeded.hard_state().commit_index)
                .unwrap_or_default(),
            entries: Vec::new(),
            leader_commit: seeded.hard_state().commit_index,
        };
        drop(seeded);
        assert!(matches!(
            store.read_index_probe(&node_id, &probe),
            Ok(ClusterKvRaftReadIndexProbeOutcome::Responded {
                response: RaftAppendEntriesResponse { success: true, .. },
                ..
            })
        ));

        // Keep the resident command session open across publication. Gating
        // only at open would let this already-hydrated authority escape.
        let mut resident =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert_eq!(
            resident
                .read_index_state()
                .expect("initial resident read")
                .current_term,
            3
        );
        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish higher term");
        store
            .publish_pending_higher_term(&node_id, 5)
            .expect("older observation cannot lower floor");
        assert_eq!(
            store.pending_higher_term(&node_id).expect("pending floor"),
            Some(7)
        );
        assert!(matches!(
            store.read_index_probe(&node_id, &probe),
            Ok(ClusterKvRaftReadIndexProbeOutcome::Busy { .. })
        ));
        assert!(matches!(
            store.apply_append_entries_with_optional_snapshot_compact(
                &node_id,
                None,
                probe.clone(),
            ),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        assert!(matches!(
            resident.read_index_state(),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        drop(resident);

        let log_index_before = store
            .open_node(&node_id)
            .expect("inspect log before rejected proposal")
            .last_log_index();
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        assert!(matches!(
            store.append_request_uncommitted(&node_id, request.clone()),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        assert_eq!(
            read_cluster_kv_request_attempt(&paths, &request.request_id)
                .expect("read rejected proposal ledger"),
            None,
            "the safety fence must reject before request-attempt durability"
        );
        assert_eq!(
            store
                .open_node(&node_id)
                .expect("inspect log after rejected proposal")
                .last_log_index(),
            log_index_before,
            "a fenced proposal must not append"
        );
        assert!(matches!(
            store.local_vote_metadata(&node_id),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        assert!(matches!(
            store.set_leader_compact(&node_id, 8),
            Err(KvError::AuthorityUnavailable { .. })
        ));

        store
            .publish_pending_higher_term(&node_id, 9)
            .expect("raise pending floor");
        let mut closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert!(matches!(
            closer.observe_pending_higher_term(7),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        assert_eq!(
            store.pending_higher_term(&node_id).expect("raised floor"),
            Some(9),
            "an older observation cannot clear a newer floor"
        );
        let mut still_fenced =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert!(matches!(
            still_fenced.read_index_state(),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        drop(still_fenced);

        closer
            .observe_pending_higher_term(9)
            .expect("persist current pending observation");
        assert_eq!(
            store.pending_higher_term(&node_id).expect("cleared floor"),
            None
        );
        assert_eq!(
            closer
                .read_index_state()
                .expect("same session reopens after durable term")
                .current_term,
            9
        );
        drop(closer);
        let durable = store.open_node(&node_id).expect("inspect durable term");
        assert_eq!(durable.hard_state().current_term, 9);
        drop(durable);
        let mut reopened = ClusterKvRaftLocalCommandStorage::new(store, node_id, |_| false);
        assert_eq!(
            reopened
                .read_index_state()
                .expect("authority read after durable term")
                .current_term,
            9
        );
    }

    #[test]
    fn durable_higher_term_is_not_refenced_by_same_or_older_republication() {
        let root = temp_raft_root("sinomo-kv-durable-higher-term-republication");
        let node_id =
            NodeId::from_legacy_named("node_durable_higher_term_republication").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 3)
            .expect("seed local leadership");

        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish higher term");
        let mut closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        closer
            .observe_pending_higher_term(7)
            .expect("make higher term durable");
        assert_eq!(
            store.pending_higher_term(&node_id).expect("cleared floor"),
            None
        );
        drop(closer);

        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("republish durable term");
        store
            .publish_pending_higher_term(&node_id, 6)
            .expect("publish older durable term");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("same and older terms stay settled"),
            None
        );
        let mut admitted =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert_eq!(
            admitted
                .read_index_state()
                .expect("durable term remains authoritative")
                .current_term,
            7
        );
        drop(admitted);

        store
            .publish_pending_higher_term(&node_id, 8)
            .expect("publish genuinely newer term");
        assert_eq!(
            store.pending_higher_term(&node_id).expect("new floor"),
            Some(8)
        );
        let mut fenced =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert!(matches!(
            fenced.read_index_state(),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        drop(fenced);

        let mut final_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        final_closer
            .observe_pending_higher_term(8)
            .expect("close newer term floor");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("newer floor cleared"),
            None
        );
    }

    #[test]
    fn durable_higher_term_watermark_resets_after_same_path_hard_state_replacement() {
        let root = temp_raft_root("sinomo-kv-durable-term-generation-replacement");
        let node_id =
            NodeId::from_legacy_named("node_durable_term_generation_replacement").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 3)
            .expect("seed local leadership");

        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish initial higher term");
        let mut initial_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        initial_closer
            .observe_pending_higher_term(7)
            .expect("make initial higher term durable");
        drop(initial_closer);
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("initial floor cleared"),
            None
        );

        let root_ino = file_identity(&wal_paths.root)
            .expect("root identity before replacement")
            .ino;
        let lock_identity =
            file_identity(&wal_paths.lock).expect("lock identity before replacement");
        let hard_state_identity =
            file_identity(&wal_paths.hard_state).expect("hard-state identity before replacement");
        let mut replacement = wal_paths
            .read_persisted_hard_state()
            .expect("read learned hard state");
        replacement.current_term = 3;
        replacement.voted_for = None;
        replacement.leader_id = None;
        wal_paths
            .write_persisted_hard_state(&replacement)
            .expect("replace only hard state under the same WAL root");
        assert_eq!(
            file_identity(&wal_paths.root)
                .expect("root identity after replacement")
                .ino,
            root_ino,
            "hard-state replacement must retain the root generation"
        );
        assert_eq!(
            file_identity(&wal_paths.lock).expect("lock identity after replacement"),
            lock_identity,
            "hard-state replacement must retain the lock generation"
        );
        assert_ne!(
            file_identity(&wal_paths.hard_state).expect("hard-state identity after replacement"),
            hard_state_identity,
            "the hard-state-only replacement must install a distinct durable file"
        );

        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish before acknowledging the replaced generation");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("old watermark suppresses publication"),
            None,
            "the old generation is still cached before the replacement is reopened"
        );
        let reopened = store
            .open_node(&node_id)
            .expect("reopen replaced durable generation");
        assert_eq!(reopened.hard_state().current_term, 3);
        drop(reopened);

        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("resurrected replacement floor"),
            Some(7),
            "acknowledging the lower replacement must resurrect the suppressed term"
        );
        let mut fenced =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert!(matches!(
            fenced.read_index_state(),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        drop(fenced);

        let mut replacement_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        replacement_closer
            .observe_pending_higher_term(7)
            .expect("make replacement generation term durable");
        drop(replacement_closer);
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("replacement floor cleared"),
            None
        );

        store
            .publish_pending_higher_term(&node_id, 8)
            .expect("publish newer term");
        assert_eq!(
            store.pending_higher_term(&node_id).expect("newer floor"),
            Some(8),
            "a genuinely newer term must still fence the replacement generation"
        );
        let mut final_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        final_closer
            .observe_pending_higher_term(8)
            .expect("close newer term floor");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("newer floor cleared"),
            None
        );
    }

    #[test]
    fn direct_authority_read_resurrects_suppressed_replacement_floor() {
        let root = temp_raft_root("sinomo-kv-direct-authority-term-replacement");
        let node_id =
            NodeId::from_legacy_named("node_direct_authority_term_replacement").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 3)
            .expect("seed local leadership");

        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish initial higher term");
        let mut initial_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        initial_closer
            .observe_pending_higher_term(7)
            .expect("make initial higher term durable");
        drop(initial_closer);

        let mut replacement = wal_paths
            .read_persisted_hard_state()
            .expect("read learned hard state");
        replacement.current_term = 3;
        replacement.voted_for = Some(node_id.clone());
        replacement.leader_id = Some(node_id.clone());
        wal_paths
            .write_persisted_hard_state(&replacement)
            .expect("install authorized lower-term hard state");
        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish before opening the replacement node");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("old watermark suppresses publication"),
            None
        );

        assert!(matches!(
            store.known_leader_id(&node_id),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("direct read restored floor"),
            Some(7),
            "the direct hard-state authority path must restore the suppressed term before admission"
        );
        let mut ordinary =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert!(matches!(
            ordinary.read_index_state(),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        drop(ordinary);

        let mut closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        closer
            .observe_pending_higher_term(7)
            .expect("make replacement term durable");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("replacement floor cleared"),
            None
        );
    }

    #[test]
    fn failed_higher_term_hard_state_persistence_keeps_floor_closed() {
        let root = temp_raft_root("sinomo-kv-higher-term-hard-state-failure");
        let node_id =
            NodeId::from_legacy_named("node_higher_term_hard_state_failure").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 3)
            .expect("seed local leadership");
        store
            .publish_pending_higher_term(&node_id, 7)
            .expect("publish higher term");

        let mut failing_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert!(matches!(
            failing_closer.observe_pending_higher_term(3),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        let hard_state_backup = wal_paths
            .root
            .join("hard-state.sobj.higher-term-test-backup");
        std::fs::rename(&wal_paths.hard_state, &hard_state_backup).expect("move hard state aside");
        std::fs::create_dir(&wal_paths.hard_state).expect("block hard-state replacement");
        let error = failing_closer
            .observe_pending_higher_term(7)
            .expect_err("higher-term hard-state failure must surface");
        assert!(
            error.to_string().contains("hard-state.sobj"),
            "unexpected error: {error}"
        );
        std::fs::remove_dir(&wal_paths.hard_state).expect("remove hard-state blocker");
        std::fs::rename(&hard_state_backup, &wal_paths.hard_state).expect("restore hard state");
        drop(failing_closer);

        assert_eq!(
            wal_paths
                .read_persisted_hard_state()
                .expect("read unchanged hard state")
                .current_term,
            3,
            "failed persistence must not advance durable hard state"
        );
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("failed floor remains visible"),
            Some(7),
            "failed persistence must not advance the durable watermark or clear the floor"
        );
        let mut ordinary =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        assert!(matches!(
            ordinary.read_index_state(),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        drop(ordinary);

        let mut final_closer =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| false);
        final_closer
            .observe_pending_higher_term(7)
            .expect("retry higher-term durability");
        assert_eq!(
            store
                .pending_higher_term(&node_id)
                .expect("retried floor cleared"),
            None
        );
    }

    #[test]
    fn cold_point_and_prefix_reads_keep_large_restored_store_indexed() {
        let root = temp_raft_root("sinomo-kv-cold-large-indexed-view");
        let node_id = NodeId::from_legacy_named("node_cold_large_indexed_view").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);

        let mut store = InProcessKvStore::new();
        for index in 0..12_000_u32 {
            store
                .put(
                    format!("/large/{index:05}"),
                    index.to_le_bytes().to_vec(),
                    None,
                )
                .expect("seed large store");
        }
        let raft_snapshot = RaftSnapshot {
            last_included_index: 1,
            last_included_term: 1,
            kv: (store.try_snapshot().expect("large snapshot")).into(),
        };
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("open durable node");
            node.apply_append_entries_with_optional_snapshot(
                Some(raft_snapshot),
                RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 1,
                    leader_id: node_id.clone(),
                    prev_log_index: 1,
                    prev_log_term: 1,
                    entries: Vec::new(),
                    leader_commit: 1,
                },
            )
            .expect("install large durable snapshot");
        }

        let read = read_cluster_kv_local_indexed_view_for_test(&paths, &node_id)
            .expect("actual normal cold indexed reader");
        let view = read.value;

        let point = read_cluster_kv_local_entry(&paths, &node_id, "/large/11999")
            .expect("cold indexed point read")
            .value
            .expect("point value");
        assert_eq!(point.value, 11_999_u32.to_le_bytes());
        let prefix = read_cluster_kv_local_prefix(&paths, &node_id, "/large/000")
            .expect("indexed prefix read");
        assert_eq!(prefix.value.len(), 100);

        assert_eq!(
            view.snapshot_materializations_for_test(),
            0,
            "point and prefix reads must not materialize the complete keyspace"
        );
        // The bounded LRU is not the caller's custody. Materialize the exact
        // returned indexed view, even if unrelated native readers evict it.
        let snapshot = view
            .try_snapshot()
            .expect("full snapshot of returned DATA view");
        assert_eq!(snapshot.entries.len(), 12_000);
        assert_eq!(view.snapshot_materializations_for_test(), 1);
        let ordinary = read_cluster_kv_local_snapshot(&paths, &node_id)
            .expect("ordinary full snapshot request");
        assert_eq!(ordinary.value.entries, snapshot.entries);
    }

    #[test]
    fn resident_cache_rejects_same_root_for_a_different_node() {
        let root = temp_raft_root("sinomo-kv-resident-node-id-fence");
        let first_node = NodeId::from_legacy_named("node_resident_id_first").expect("first node");
        let second_node =
            NodeId::from_legacy_named("node_resident_id_second").expect("second node");
        let wal_paths = KvWalPaths::new(&root);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        drop(
            DurableRaftKvNode::open_resident_inner(
                first_node,
                wal_paths.clone(),
                false,
                Duration::ZERO,
            )
            .expect("seed first resident owner"),
        );
        drop(
            DurableRaftKvNode::open_resident_inner(
                second_node,
                wal_paths.clone(),
                false,
                Duration::ZERO,
            )
            .expect("open same root for second node"),
        );
        assert_eq!(
            resident_raft_open_counts_for_test(&wal_paths.root),
            (2, 0),
            "node identity mismatch must force a cold reopen"
        );
    }

    #[cfg(unix)]
    #[test]
    fn resident_cache_rejects_replaced_empty_durable_root() {
        let root = temp_raft_root("sinomo-kv-resident-root-replacement");
        let node_id = NodeId::from_legacy_named("node_resident_root_replacement").expect("node");
        let wal_paths = KvWalPaths::new(&root);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);

        drop(
            DurableRaftKvNode::open_resident_inner(
                node_id.clone(),
                wal_paths.clone(),
                false,
                Duration::ZERO,
            )
            .expect("seed empty resident root"),
        );
        let retired_root = root.with_extension("retired");
        std::fs::rename(&root, &retired_root).expect("replace durable root while old lock is open");
        {
            let mut replacement = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
                .expect("open replacement durable root");
            replacement
                .become_leader(7)
                .expect("persist replacement term");
        }

        let reopened = DurableRaftKvNode::open_resident_inner(
            node_id,
            wal_paths.clone(),
            false,
            Duration::ZERO,
        )
        .expect("resident open after root replacement");
        assert_eq!(reopened.hard_state().current_term, 7);
        assert_eq!(
            resident_raft_open_counts_for_test(&wal_paths.root),
            (2, 0),
            "root and lock replacement must invalidate an otherwise-empty cached resident"
        );
    }

    #[test]
    fn local_snapshot_reads_registered_resident_node_without_flock_contention() {
        let root = temp_raft_root("sinomo-kv-resident-local-snapshot");
        let node_id = NodeId::from_legacy_named("node_resident_local_snapshot").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        {
            let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
            let entry = storage
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/resident/snapshot".to_string(),
                    value: b"visible".to_vec(),
                    lease_id: None,
                })))
                .expect("append");
            storage
                .commit_index_with_events(entry.index)
                .expect("commit");
        }

        let read = read_cluster_kv_local_snapshot(&paths, &node_id)
            .expect("local snapshot from registered resident node");
        assert_eq!(
            read.value
                .get("/resident/snapshot")
                .expect("resident snapshot value")
                .value,
            b"visible"
        );
        assert_eq!(read.applied_index, 1);
    }

    #[test]
    fn local_reads_fall_back_immediately_when_nonresident_raft_flock_is_held() {
        let root = temp_raft_root("sinomo-kv-local-read-nonresident-busy");
        let node_id = NodeId::from_legacy_named("node_local_read_nonresident_busy").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);
        let mut materialized = InProcessKvStore::new();
        materialized
            .put("/cached/a", b"a".to_vec(), None)
            .expect("seed cached a");
        materialized
            .put("/cached/b", b"b".to_vec(), None)
            .expect("seed cached b");
        let cached_snapshot = materialized.try_snapshot().expect("cached snapshot");
        write_cluster_kv_snapshot(&paths, &cached_snapshot).expect("write cached snapshot");

        let _held = DurableRaftKvNode::open(node_id.clone(), wal_paths.clone())
            .expect("hold operation-scoped raft flock");
        assert!(
            !registered_resident_raft_node_exists(&wal_paths),
            "fixture must exercise a lock owner outside the resident registry"
        );

        let started = Instant::now();
        let snapshot = read_cluster_kv_local_snapshot(&paths, &node_id)
            .expect("snapshot should fall back to materialized view");
        let entry = read_cluster_kv_local_entry(&paths, &node_id, "/cached/a")
            .expect("point read should fall back to materialized view");
        let prefix = read_cluster_kv_local_prefix(&paths, &node_id, "/cached/")
            .expect("prefix read should fall back to materialized view");
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "local read fallback must not wait for the normal Raft flock timeout"
        );
        assert_eq!(snapshot.revision, cached_snapshot.revision);
        assert_eq!(snapshot.applied_index, 0);
        assert_eq!(snapshot.observed_term, 0);
        assert!(snapshot.known_leader.is_none());
        assert_eq!(entry.value.expect("cached point value").value, b"a");
        assert_eq!(entry.applied_index, 0);
        assert_eq!(
            prefix
                .value
                .into_iter()
                .map(|entry| entry.key)
                .collect::<Vec<_>>(),
            vec!["/cached/a", "/cached/b"]
        );
        assert_eq!(prefix.applied_index, 0);
        assert_eq!(
            resident_raft_open_counts_for_test(&wal_paths.root),
            (0, 0),
            "busy nonresident read probes must not be reported as resident cache misses"
        );
    }

    #[test]
    fn observational_snapshot_skips_flock_wait_for_identity_fenced_resident_writer() {
        let root = temp_raft_root("sinomo-kv-observational-resident-busy");
        let node_id = NodeId::from_legacy_named("node_observational_resident_busy").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        {
            let mut seed = paths.local_raft_command_storage(node_id.clone(), |_| false);
            let entry = seed
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/cached/observational".to_string(),
                    value: b"fallback".to_vec(),
                    lease_id: None,
                })))
                .expect("append durable materialized seed");
            seed.commit_index_with_events(entry.index)
                .expect("commit durable materialized seed");
        }

        let mut writer = paths.local_raft_command_storage(node_id.clone(), |_| false);
        writer
            .read_index_state()
            .expect("check out identity-fenced resident writer");
        reset_nonresident_raft_open_attempts_for_test(&wal_paths.root);

        let started = Instant::now();
        let snapshot = read_cluster_kv_current_snapshot_arc_for_node(&paths, node_id.clone())
            .expect("observational materialized fallback");
        let elapsed = started.elapsed();
        assert_eq!(
            snapshot
                .get("/cached/observational")
                .expect("materialized value")
                .value,
            b"fallback"
        );
        assert_eq!(
            nonresident_raft_open_attempts_for_test(&wal_paths.root),
            0,
            "known resident ownership must bypass the doomed nonresident flock attempt"
        );
        assert!(
            elapsed < RAFT_LOCAL_READ_LOCK_WAIT,
            "observational fallback took {elapsed:?}, expected less than {RAFT_LOCAL_READ_LOCK_WAIT:?}"
        );

        // Refresh cannot make progress while this process already owns the
        // canonical resident writer. It must use the same immediate fallback
        // instead of performing a known-doomed flock attempt.
        reset_nonresident_raft_open_attempts_for_test(&wal_paths.root);
        let refresh_started = Instant::now();
        let refreshed = paths
            .local_cache()
            .current_snapshot_arc(node_id.clone())
            .expect("refresh path uses immediate busy fallback");
        let refresh_elapsed = refresh_started.elapsed();
        assert_eq!(
            refreshed
                .get("/cached/observational")
                .expect("refresh fallback value")
                .value,
            b"fallback"
        );
        assert_eq!(
            nonresident_raft_open_attempts_for_test(&wal_paths.root),
            0,
            "refresh path must bypass the known-doomed durable-open attempt"
        );
        assert!(
            refresh_elapsed < RAFT_LOCAL_READ_LOCK_WAIT,
            "refresh fallback took {refresh_elapsed:?}, expected less than {RAFT_LOCAL_READ_LOCK_WAIT:?}"
        );
        drop(writer);
    }

    #[test]
    fn incremental_event_lookup_binary_searches_large_retained_history() {
        let mut store = InProcessKvStore::new();
        for index in 0..MAX_RETAINED_EVENTS {
            store
                .put(format!("/history/{index:04}"), vec![b'x'], None)
                .expect("append retained event");
        }
        let previous_revision = KvRevision(store.revision().0.saturating_sub(1));
        reset_events_after_revision_partition_probes_for_test();
        let events = store
            .events_after_revision(previous_revision)
            .expect("read event suffix");
        let probes = events_after_revision_partition_probes_for_test();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].revision, store.revision());
        assert!(
            probes <= 16,
            "partition lookup should be logarithmic for {MAX_RETAINED_EVENTS} events, observed {probes} probes"
        );
    }

    #[test]
    fn resident_checkout_zero_wait_reports_busy() {
        let root = temp_raft_root("sinomo-kv-resident-zero-wait");
        let node_id = NodeId::from_legacy_named("node_resident_zero_wait").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        storage.read_index_state().expect("hold resident checkout");

        assert!(matches!(
            DurableRaftKvNode::open_resident_inner(
                node_id.clone(),
                paths.raft_wal_paths(&node_id),
                false,
                Duration::ZERO,
            ),
            Err(KvError::Busy { .. })
        ));
    }

    #[test]
    fn durable_raft_save_snapshot_skips_identical_wal_tail_rewrite() {
        let root = temp_raft_root("sinomo-kv-snapshot-no-wal-rewrite");
        let node_id = NodeId::from_legacy_named("node_snapshot_no_wal_rewrite").expect("node");
        let paths = KvWalPaths::new(&root);
        {
            let mut node = DurableRaftKvNode::open(node_id, paths.clone()).expect("open");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/snapshot/no-rewrite".to_string(),
                        value: b"value".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append");
            node.commit_to(entry.index).expect("commit");
            node.save_snapshot().expect("initial snapshot");

            let before = fs::metadata(&paths.wal).expect("wal metadata before");
            let snapshot_before = fs::metadata(&paths.snapshot).expect("snapshot metadata before");
            thread::sleep(Duration::from_millis(20));
            node.save_snapshot().expect("unchanged snapshot");
            let after = fs::metadata(&paths.wal).expect("wal metadata after");
            let snapshot_after = fs::metadata(&paths.snapshot).expect("snapshot metadata after");

            assert_eq!(before.len(), after.len());
            assert_eq!(file_ino(&before), file_ino(&after));
            assert_eq!(
                before.modified().ok(),
                after.modified().ok(),
                "unchanged snapshot compaction should not rewrite an identical WAL tail"
            );
            assert_eq!(snapshot_before.len(), snapshot_after.len());
            assert_eq!(file_ino(&snapshot_before), file_ino(&snapshot_after));
            assert_eq!(
                snapshot_before.modified().ok(),
                snapshot_after.modified().ok(),
                "unchanged snapshot save should not rewrite an identical snapshot object"
            );
        }
    }

    #[test]
    fn cluster_kv_raft_compaction_policy_skips_idle_retained_tail() {
        let root = temp_raft_root("sinomo-kv-compaction-policy-idle");
        let node_id = NodeId::from_legacy_named("node_compaction_policy_idle").expect("node");
        let paths = KvWalPaths::new(&root);
        let mut node = DurableRaftKvNode::open(node_id, paths.clone()).expect("open");
        let entry = node
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/compaction/idle".to_string(),
                    value: b"value".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append");
        node.commit_to(entry.index).expect("commit");
        node.save_snapshot().expect("initial snapshot");
        let snapshot_before = fs::metadata(&paths.snapshot).expect("snapshot before");
        thread::sleep(Duration::from_millis(20));

        let compacted = compact_cluster_kv_raft_node_if_needed(
            &mut node,
            snapshot_before.len(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        )
        .expect("compaction policy");

        let snapshot_after = fs::metadata(&paths.snapshot).expect("snapshot after");
        assert!(!compacted);
        assert_eq!(snapshot_before.len(), snapshot_after.len());
        assert_eq!(file_ino(&snapshot_before), file_ino(&snapshot_after));
        assert_eq!(
            snapshot_before.modified().ok(),
            snapshot_after.modified().ok()
        );
        drop(node);
    }

    struct ClusterKvRaftSnapshotByteLimitGuard {
        previous: u64,
    }

    impl ClusterKvRaftSnapshotByteLimitGuard {
        fn install(limit: u64) -> Self {
            Self {
                previous: set_cluster_kv_raft_snapshot_byte_limit_for_test(limit),
            }
        }
    }

    impl Drop for ClusterKvRaftSnapshotByteLimitGuard {
        fn drop(&mut self) {
            set_cluster_kv_raft_snapshot_byte_limit_for_test(self.previous);
        }
    }

    #[test]
    fn cluster_kv_raft_store_oversized_snapshot_with_compacted_events_is_idle_on_open() {
        let _limit_guard = ClusterKvRaftSnapshotByteLimitGuard::install(1);
        let root = temp_raft_root("sinomo-kv-raft-oversized-snapshot-idle");
        let node_id = NodeId::from_legacy_named("node_oversized_snapshot_idle").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);

        {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), wal_paths.clone()).expect("open");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/oversized/snapshot/value".to_string(),
                        value: b"value".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append");
            node.commit_to(entry.index).expect("commit");
            node.compact_event_history_to(MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS);
            node.save_snapshot().expect("snapshot");
            assert!(
                node.store().event_history_len() <= MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
                "fixture should have no compactable event-history tail"
            );
        }

        let before = fs::metadata(&wal_paths.snapshot).expect("snapshot before");
        assert!(
            before.len() > 1,
            "test threshold should make this ordinary snapshot look oversized"
        );
        thread::sleep(Duration::from_millis(20));
        let store = ClusterKvRaftStore::new(paths, default_cluster_kv_raft_compaction_policy());
        let reopened = store.open_node(&node_id).expect("open compacted snapshot");
        assert_eq!(reopened.snapshot_index(), 1);
        drop(reopened);
        let after = fs::metadata(&wal_paths.snapshot).expect("snapshot after");

        assert_eq!(before.len(), after.len());
        assert_eq!(
            before.modified().ok(),
            after.modified().ok(),
            "oversized snapshots without compactable event history should not be re-saved on idle open"
        );
    }

    #[test]
    fn cluster_kv_raft_compaction_policy_compacts_after_progress_watermark() {
        let root = temp_raft_root("sinomo-kv-compaction-policy-progress");
        let node_id = NodeId::from_legacy_named("node_compaction_policy_progress").expect("node");
        let paths = KvWalPaths::new(&root);
        let mut node = DurableRaftKvNode::open(node_id, paths).expect("open");
        let command_count = RAFT_COMPACTION_RETAINED_ENTRIES
            .saturating_mul(2)
            .saturating_add(1);
        for index in 1..=command_count {
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: format!("/compaction/progress/{index}"),
                        value: index.to_be_bytes().to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append");
            node.commit_to(entry.index).expect("commit");
        }

        assert!(cluster_kv_raft_node_should_compact(
            &node,
            0,
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        ));
        assert!(
            compact_cluster_kv_raft_node_if_needed(
                &mut node,
                0,
                ClusterKvRaftCompactionPolicy {
                    max_snapshot_bytes: u64::MAX,
                    max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
                },
            )
            .expect("compact")
        );
        assert_eq!(node.snapshot_index(), command_count);
        assert!(node.log().len() <= RAFT_COMPACTION_RETAINED_ENTRIES as usize);
        drop(node);
    }

    #[test]
    fn cluster_kv_raft_reads_and_uncommitted_append_do_not_compact_after_progress_watermark() {
        let root = temp_raft_root("sinomo-kv-raft-store-read-open-no-compaction");
        let node_id =
            NodeId::from_legacy_named("node_raft_store_read_open_no_compaction").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let wal_paths = paths.raft_wal_paths(&node_id);
        let command_count = RAFT_COMPACTION_RETAINED_ENTRIES
            .saturating_mul(2)
            .saturating_add(1);
        {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), wal_paths.clone()).expect("open");
            for index in 1..=command_count {
                let entry = node
                    .append_local_command(
                        1,
                        KvCommand::Op(KvOp::Put {
                            key: format!("/async-open/compaction/{index}"),
                            value: index.to_be_bytes().to_vec(),
                            lease_id: None,
                        }),
                    )
                    .expect("append");
                node.commit_to(entry.index).expect("commit");
            }
            assert_eq!(node.snapshot_index(), 0);
        }

        let policy = ClusterKvRaftCompactionPolicy {
            max_snapshot_bytes: u64::MAX,
            max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
        };
        let store = ClusterKvRaftStore::new(paths, policy);
        let expected_key = format!("/async-open/compaction/{command_count}");
        let mut storage =
            ClusterKvRaftLocalCommandStorage::new(store.clone(), node_id.clone(), |_| true);
        let read = storage
            .read_index_entry(&expected_key)
            .expect("read index entry")
            .expect("read index value");
        assert_eq!(read.value, command_count.to_be_bytes().to_vec());
        drop(storage);

        let pending = store
            .append_command_uncommitted(
                &node_id,
                KvCommand::Op(KvOp::Put {
                    key: "/async-open/compaction/pending".to_string(),
                    value: b"pending".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append uncommitted command without checkpointing");
        assert_eq!(pending.index, command_count.saturating_add(1));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let node = runtime
            .block_on(store.open_node_async(&node_id))
            .expect("open async");

        assert!(cluster_kv_raft_node_should_compact(&node, 0, policy));
        assert_eq!(
            node.snapshot_index(),
            0,
            "read-only opens must not run a full-store checkpoint"
        );
        assert_eq!(node.log().len(), command_count.saturating_add(1) as usize);
        drop(node);
    }

    #[test]
    fn cluster_kv_raft_store_applies_vote_and_leader_updates() {
        let root = temp_raft_root("sinomo-kv-raft-store-vote-leader");
        let node_id = NodeId::from_legacy_named("node_raft_store_vote_leader").expect("node");
        let candidate_id =
            NodeId::from_legacy_named("node_raft_store_candidate").expect("candidate");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );

        let metadata = store
            .local_vote_metadata(&node_id)
            .expect("initial vote metadata");
        assert_eq!(
            metadata,
            ClusterKvRaftLocalVoteMetadata {
                writer_protocol: Default::default(),
                current_term: 1,
                last_log_index: 0,
                last_log_term: 0,
            }
        );
        assert_eq!(store.last_log_index(&node_id).expect("last log index"), 0);

        let vote = store
            .apply_vote(
                &node_id,
                RaftRequestVoteRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    candidate_id: candidate_id.clone(),
                    last_log_index: 0,
                    last_log_term: 0,
                },
            )
            .expect("apply vote");
        assert!(vote.vote_granted);
        assert_eq!(vote.term, 2);
        let hard_state = paths
            .raft_wal_paths(&node_id)
            .read_persisted_hard_state()
            .expect("read hard state after vote");
        assert_eq!(hard_state.current_term, 2);
        assert_eq!(hard_state.voted_for.as_ref(), Some(&candidate_id));
        assert!(hard_state.leader_id.is_none());

        let observed = store.observe_term(&node_id, 3).expect("observe term");
        assert!(observed.is_some());
        let hard_state = paths
            .raft_wal_paths(&node_id)
            .read_persisted_hard_state()
            .expect("read hard state after term");
        assert_eq!(hard_state.current_term, 3);
        assert!(hard_state.voted_for.is_none());
        assert!(hard_state.leader_id.is_none());

        store.set_leader(&node_id, 3).expect("set leader");
        let hard_state = paths
            .raft_wal_paths(&node_id)
            .read_persisted_hard_state()
            .expect("read hard state after leader");
        assert_eq!(hard_state.current_term, 3);
        assert_eq!(hard_state.voted_for.as_ref(), Some(&node_id));
        assert_eq!(hard_state.leader_id.as_ref(), Some(&node_id));
        assert_eq!(
            store
                .known_leader_id(&node_id)
                .expect("known leader after set")
                .as_ref(),
            Some(&node_id)
        );

        store.clear_leader(&node_id).expect("clear leader");
        let hard_state = paths
            .raft_wal_paths(&node_id)
            .read_persisted_hard_state()
            .expect("read hard state after clear");
        assert_eq!(hard_state.current_term, 3);
        assert_eq!(hard_state.voted_for.as_ref(), Some(&node_id));
        assert!(hard_state.leader_id.is_none());
        assert_eq!(
            store
                .known_leader_id(&node_id)
                .expect("known leader after clear"),
            None
        );
    }

    #[test]
    fn cluster_kv_raft_store_applies_append_and_reports_rejections() {
        let root = temp_raft_root("sinomo-kv-raft-store-append");
        let follower_id =
            NodeId::from_legacy_named("node_raft_store_append_follower").expect("follower");
        let leader_id = NodeId::from_legacy_named("node_raft_store_append_leader").expect("leader");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );

        let (outcome, wrote_snapshot) = store
            .apply_append_entries_with_optional_snapshot_and_publish(
                &follower_id,
                None,
                RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    leader_id: leader_id.clone(),
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![KvLogEntry {
                        index: 1,
                        term: 2,
                        request_id: KvRequestId::generate(),
                        command: KvCommand::Op(KvOp::Put {
                            key: "/raft-store/append".to_string(),
                            value: b"value".to_vec(),
                            lease_id: None,
                        }),
                        revision: KvRevision::ZERO,
                    }],
                    leader_commit: 1,
                },
                |_| false,
            )
            .expect("apply append");

        assert!(outcome.response.success);
        assert!(wrote_snapshot);
        assert!(!outcome.snapshot_restored);
        assert_eq!(outcome.committed_events.len(), 1);
        assert_eq!(outcome.committed_events[0].key, "/raft-store/append");
        assert_eq!(
            outcome
                .snapshot
                .get("/raft-store/append")
                .expect("entry")
                .value,
            b"value".to_vec()
        );
        assert_eq!(
            read_cluster_kv_cached_snapshot(&paths)
                .expect("published snapshot")
                .get("/raft-store/append")
                .expect("published entry")
                .value,
            b"value".to_vec()
        );

        let append_rejection = store
            .append_entries_rejection_response(&follower_id)
            .expect("append rejection");
        assert_eq!(
            append_rejection,
            RaftAppendEntriesResponse {
                term: 2,
                success: false,
                match_index: 1,
            }
        );
        let vote_rejection = store
            .request_vote_rejection_response(&follower_id)
            .expect("vote rejection");
        assert_eq!(
            vote_rejection,
            RaftRequestVoteResponse {
                term: 2,
                vote_granted: false,
            }
        );
    }

    #[test]
    fn cluster_kv_raft_store_builds_vote_responses() {
        let root = temp_raft_root("sinomo-kv-raft-store-vote-response");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let local_id =
            NodeId::from_legacy_named("node_raft_store_vote_response_local").expect("local");
        let candidate_id = NodeId::from_legacy_named("node_raft_store_vote_response_candidate")
            .expect("candidate");
        let mut state = ClusterBootstrapState::initialized_locally(
            Id::from_legacy_named("cluster_raft_store_vote_response").expect("cluster"),
            "raft vote response",
            local_id.clone(),
            "local",
            "pk-local",
            OffsetDateTime::now_utc(),
        );
        let capabilities = sinomo_node::main_daemon_capabilities(&ClusterMemberRole::Voter);
        state.members[0].capabilities = capabilities.clone();
        state.members[0].allowed_capabilities = capabilities;
        assert!(cluster_kv_raft_candidate_is_authorized_voter(
            &state, &local_id
        ));

        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let granted = store
            .apply_vote_response(
                &state,
                RaftRequestVoteRequest {
                    writer_protocol: Default::default(),
                    term: 1,
                    candidate_id: candidate_id.clone(),
                    last_log_index: 0,
                    last_log_term: 0,
                },
            )
            .expect("vote response");
        assert!(granted.accepted);
        assert_eq!(granted.detail, "raft vote granted");
        assert_eq!(granted.state, state);
        assert_eq!(
            granted.vote,
            RaftRequestVoteResponse {
                term: 1,
                vote_granted: true,
            }
        );

        let rejected = store
            .cluster_raft_vote_rejection_response(
                &granted.state,
                "raft vote rejected for unauthorized or mismatched candidate".to_string(),
            )
            .expect("vote rejection response");
        assert!(!rejected.accepted);
        assert!(!rejected.vote.vote_granted);
        assert_eq!(rejected.vote.term, 1);
        assert!(rejected.detail.contains("unauthorized"));
    }

    #[test]
    fn term_bearing_vote_validates_committed_config_and_applies_in_one_operation() {
        let root = temp_raft_root("sinomo-kv-vote-config-single-operation");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let local_id =
            NodeId::from_legacy_named("node_vote_config_single_operation_local").expect("local");
        let candidate_id = NodeId::from_legacy_named("node_vote_config_single_operation_candidate")
            .expect("candidate");
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        store
            .set_leader_compact(&local_id, 1)
            .expect("establish initial leader");
        let config = ClusterKvRaftConfigRecord {
            cluster_id: Id::from_legacy_named("cluster_vote_config_single_operation")
                .expect("cluster"),
            term: 1,
            kv_revision: 1,
            voters: vec![local_id.clone(), candidate_id.clone()],
            learners: Vec::new(),
            non_voting: Vec::new(),
            updated_at: OffsetDateTime::now_utc(),
        };
        let mut storage = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            local_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let entry = storage
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: cluster_kv_raft_config_key(),
                value: encode_kv_value(&config).expect("encode committed config"),
                lease_id: None,
            })))
            .expect("append committed config");
        storage
            .commit_index_compact(entry.index)
            .expect("commit config");
        storage.release_session_after_commit();
        drop(storage);

        store
            .publish_pending_higher_term(&local_id, 2)
            .expect("publish incoming vote term");
        let operation_guard = lock_cluster_kv_raft_operation_for_paths(&paths)
            .expect("acquire foreground vote operation");
        let validated = store
            .apply_vote_after_config_validation(
                &operation_guard,
                &local_id,
                RaftRequestVoteRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    candidate_id,
                    last_log_index: entry.index,
                    last_log_term: entry.term,
                },
                |config_entry| {
                    let observed = config_entry
                        .expect("committed config is visible in vote session")
                        .decode::<ClusterKvRaftConfigRecord>()
                        .expect("decode committed config");
                    Ok::<_, ()>(ClusterKvRaftVoteDisposition::Apply(observed))
                },
            )
            .expect("apply foreground vote")
            .expect("validate committed config");
        assert_eq!(validated.1, config);
        assert_eq!(
            validated.0,
            RaftRequestVoteResponse {
                term: 2,
                vote_granted: true,
            }
        );
        assert_eq!(
            store
                .pending_higher_term(&local_id)
                .expect("read cleared term floor"),
            None,
            "the foreground vote must durably close its published term fence"
        );
    }

    #[test]
    fn resident_read_projection_fails_closed_while_higher_term_is_pending() {
        let root = temp_raft_root("sinomo-kv-resident-read-pending-term");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let node_id = NodeId::from_legacy_named("node_resident_read_pending_term").expect("node");
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        store
            .set_leader_compact(&node_id, 1)
            .expect("establish resident leader");
        store
            .publish_pending_higher_term(&node_id, 2)
            .expect("publish higher term floor");
        let callback_ran = std::sync::atomic::AtomicBool::new(false);
        let result = with_cluster_kv_resident_read_projection(
            &paths.raft_wal_paths(&node_id),
            &node_id,
            |_| callback_ran.store(true, Ordering::SeqCst),
        )
        .expect("resident remains available");
        assert!(matches!(result, Err(KvError::AuthorityUnavailable { .. })));
        assert!(
            !callback_ran.load(Ordering::SeqCst),
            "a pending higher term must fence the immutable resident read before projection"
        );
        store
            .observe_term_compact(&node_id, 2)
            .expect("durably close test term floor");
    }

    #[test]
    fn captured_compact_commit_survives_dropped_caller_without_later_mutation() {
        for checkpoint in [false, true] {
            let root = temp_raft_root(if checkpoint {
                "sinomo-kv-captured-checkpoint-drop"
            } else {
                "sinomo-kv-captured-delta-drop"
            });
            let paths = ClusterKvPaths::new(&root);
            let node = NodeId::from_legacy_named("node_captured_compact_drop").unwrap();
            let store = ClusterKvRaftStore::new(
                paths.clone(),
                ClusterKvRaftCompactionPolicy {
                    max_snapshot_bytes: if checkpoint { 0 } else { u64::MAX },
                    max_snapshot_events: if checkpoint {
                        0
                    } else {
                        MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS
                    },
                },
            );
            store.set_leader_compact(&node, 1).unwrap();
            if checkpoint {
                // The real compaction policy requires a shrinkable existing
                // snapshot and retained events above its configured limit.
                store.open_node(&node).unwrap().save_snapshot().unwrap();
            }
            let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
            let captured = Arc::clone(&seen);
            let callback_store = store.clone();
            let callback_node = node.clone();
            let _subscription = subscribe_committed_observations(&paths, move |event| {
                callback_store
                    .locked_local_vote_metadata_before(
                        &callback_node,
                        Instant::now() + Duration::from_millis(100),
                    )
                    .expect("native callbacks run after real storage ownership releases");
                captured.lock().unwrap().push(event.clone());
            });
            let capacity =
                try_admit_committed_observation(&paths, KvObservationProposalOwnership::Required)
                    .unwrap();
            let mut storage = ClusterKvRaftLocalCommandStorage::new(
                store.clone(),
                node.clone(),
                cluster_kv_key_can_defer_materialized_snapshot as fn(&str) -> bool,
            )
            .with_observation_capacity(capacity);
            let proposal = ClusterKvRaftCommitSequenceGuard::new(
                lock_cluster_kv_commit_sequence(&paths, Duration::from_secs(1)).unwrap(),
                storage.observation_proposal_fence().unwrap(),
            );
            let key = "/dfs/filesystems/captured/metadata-shards/root";
            let entry = storage
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: key.into(),
                    value: b"captured-native-authority".to_vec(),
                    lease_id: None,
                })))
                .unwrap();
            storage.release_session_for_quorum();
            let commit = storage.commit_index_compact(entry.index).unwrap();
            let revision = commit.read_state.revision;
            assert_eq!(commit.checkpoint_snapshot.is_some(), checkpoint);
            assert!(seen.lock().unwrap().is_empty());

            // Cancellation can discard the completed blocking phase's result
            // before its caller reaches the later post-commit publisher.
            // The complete native payload must remain owned by that phase.
            drop(commit);
            storage.release_session_after_commit();
            assert!(
                seen.lock().unwrap().is_empty(),
                "the proposal owner still fences every subscriber callback"
            );
            drop(proposal);
            drop(storage);

            let observations = seen.lock().unwrap();
            assert_eq!(observations.len(), if checkpoint { 2 } else { 1 });
            assert!(
                matches!(observations[0].value, KvCommittedObservationValue::Delta(_)),
                "dropping an available capture must not manufacture an authority gap"
            );
            let KvCommittedObservationValue::Delta(delta) = &observations[0].value else {
                unreachable!();
            };
            assert_eq!(delta.events.len(), 1);
            assert_eq!(delta.events[0].key, key);
            assert_eq!(delta.final_key_states.len(), 1);
            assert_eq!(
                delta.final_key_states[0].entry.as_ref().unwrap().value,
                b"captured-native-authority"
            );
            for observation in observations.iter() {
                assert_eq!(observation.revision, Some(revision));
                assert_eq!(observation.applied_index, Some(entry.index));
            }
            if checkpoint {
                assert_eq!(observations[1].kind, KvCommittedObservationKind::Checkpoint);
                assert!(matches!(
                    observations[1].value,
                    KvCommittedObservationValue::Snapshot(_)
                ));
            }
            drop(observations);

            // No mutation or explicit unbounded warm-up follows cancellation.
            // The ordinary bounded native ReadIndex projection must remain
            // available for the gap/readiness owner's fresh quorum proof.
            let mut read = ClusterKvRaftLocalCommandStorage::new_read_index_with_operation_deadline(
                store,
                node,
                cluster_kv_key_can_defer_materialized_snapshot as fn(&str) -> bool,
                Instant::now() + Duration::from_secs(1),
            );
            let state = read.read_index_state().unwrap();
            assert_eq!(state.applied_index, entry.index);
            assert_eq!(state.revision, revision);
            assert_eq!(
                read.read_index_entry(key).unwrap().unwrap().value,
                b"captured-native-authority"
            );
        }
    }

    #[test]
    fn legacy_native_publication_delivers_delta_and_releases_locked_commit_owner() {
        let root = temp_raft_root("sinomo-kv-legacy-ordered-delta");
        let paths = ClusterKvPaths::new(&root);
        let store = paths.raft_store();
        let node = NodeId::from_legacy_named("node_legacy_ordered_delta").unwrap();
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&observed);
        let read_store = store.clone();
        let callback_node = node.clone();
        let _subscription = subscribe_committed_observations(&paths, move |event| {
            read_store
                .locked_local_vote_metadata_before(
                    &callback_node,
                    Instant::now() + Duration::from_millis(100),
                )
                .expect("callback runs after real native operation ownership releases");
            seen.lock().unwrap().push((
                event.revision,
                event.applied_index,
                matches!(event.value, KvCommittedObservationValue::Delta(_)),
            ));
        });
        let put = |key: &str| {
            KvCommand::Op(KvOp::Put {
                key: key.into(),
                value: b"value".to_vec(),
                lease_id: None,
            })
        };
        store
            .append_command_with_response_and_publish_report(&node, put("/legacy/one"), |_| false)
            .unwrap();
        let entry = store
            .locked_append_request_uncommitted(
                &node,
                KvCommandRequest::generated(put("/legacy/two")),
            )
            .unwrap();
        store
            .locked_commit_index_with_events_and_publish_report(&node, entry.index, |_| false)
            .unwrap();
        assert_eq!(
            observed.lock().unwrap().as_slice(),
            &[
                (Some(KvRevision(1)), Some(1), true),
                (Some(KvRevision(2)), Some(2), true),
            ],
            "real legacy commits must deliver deltas without fabricated discontinuities"
        );
    }

    #[test]
    fn full_follower_publication_keeps_restored_and_terminal_views_distinct() {
        let donor_root = temp_raft_root("sinomo-kv-full-follower-donor");
        let donor_paths = ClusterKvPaths::new(&donor_root);
        let donor_id = NodeId::from_legacy_named("node_full_follower_donor").unwrap();
        let donor = donor_paths.raft_store();
        donor
            .append_command_with_response_and_publish_report(
                &donor_id,
                KvCommand::Op(KvOp::Put {
                    key: "/follower/installed".into(),
                    value: b"one".to_vec(),
                    lease_id: None,
                }),
                |_| false,
            )
            .unwrap();
        let installed = donor.open_node(&donor_id).unwrap().save_snapshot().unwrap();
        let root = temp_raft_root("sinomo-kv-full-follower-terminal");
        let paths = ClusterKvPaths::new(&root);
        let follower_id = NodeId::from_legacy_named("node_full_follower_terminal").unwrap();
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&observed);
        let _subscription = subscribe_committed_observations(&paths, move |event| {
            let kind = match &event.value {
                KvCommittedObservationValue::Snapshot(_) => "snapshot",
                KvCommittedObservationValue::Delta(delta) => {
                    assert_eq!(delta.events.len(), 1);
                    assert_eq!(delta.events[0].key, "/follower/appended");
                    "delta"
                }
                KvCommittedObservationValue::Discontinuity(_) => "gap",
            };
            seen.lock()
                .unwrap()
                .push((kind, event.revision, event.applied_index));
        });
        let (outcome, _) = paths
            .raft_store()
            .apply_append_entries_with_optional_snapshot_and_publish(
                &follower_id,
                Some(installed),
                RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 1,
                    leader_id: donor_id,
                    prev_log_index: 1,
                    prev_log_term: 1,
                    entries: vec![KvLogEntry {
                        index: 2,
                        term: 1,
                        request_id: KvRequestId::generate(),
                        command: KvCommand::Op(KvOp::Put {
                            key: "/follower/appended".into(),
                            value: b"two".to_vec(),
                            lease_id: None,
                        }),
                        revision: KvRevision::ZERO,
                    }],
                    leader_commit: 2,
                },
                |_| false,
            )
            .unwrap();
        assert_eq!(outcome.snapshot.revision, KvRevision(2));
        assert!(outcome.snapshot.get("/follower/appended").is_some());
        let installed = outcome.restored_snapshot.as_ref().unwrap();
        assert_eq!(installed.revision, KvRevision(1));
        assert!(installed.get("/follower/appended").is_none());
        assert_eq!(
            observed.lock().unwrap().as_slice(),
            &[
                ("snapshot", Some(KvRevision(1)), Some(1)),
                ("delta", Some(KvRevision(2)), Some(2)),
            ]
        );
        assert!(
            paths
                .local_cache()
                .cached_snapshot()
                .unwrap()
                .get("/follower/appended")
                .is_some()
        );
    }

    fn follower_restore_tail_observes_only_actual_applied_progress(
        compact: bool,
        index_only: bool,
    ) {
        let donor_root = temp_raft_root("sinomo-kv-restore-tail-donor");
        let donor_paths = ClusterKvPaths::new(&donor_root);
        let donor_id = NodeId::from_legacy_named("node_restore_tail_donor").unwrap();
        let donor = donor_paths.raft_store();
        donor
            .append_command_with_response_and_publish_report(
                &donor_id,
                KvCommand::Op(KvOp::Put {
                    key: "/restore/installed".into(),
                    value: b"one".to_vec(),
                    lease_id: None,
                }),
                |_| false,
            )
            .unwrap();
        let installed = donor.open_node(&donor_id).unwrap().save_snapshot().unwrap();
        assert_eq!(installed.last_included_index, 1);
        let root = temp_raft_root("sinomo-kv-restore-tail-follower");
        let paths = ClusterKvPaths::new(&root);
        let follower = NodeId::from_legacy_named("node_restore_tail_follower").unwrap();
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = Arc::clone(&captured);
        let _subscription = subscribe_committed_observations(&paths, move |event| {
            let tag = match &event.value {
                KvCommittedObservationValue::Snapshot(snapshot) => {
                    assert!(snapshot.get("/restore/installed").is_some());
                    "snapshot"
                }
                KvCommittedObservationValue::Delta(delta) => {
                    assert!(delta.events.is_empty());
                    assert!(delta.final_key_states.is_empty());
                    "delta"
                }
                KvCommittedObservationValue::Discontinuity(_) => {
                    panic!("complete native restore cannot fabricate a gap")
                }
            };
            observed
                .lock()
                .unwrap()
                .push((tag, event.revision, event.applied_index));
        });
        let append = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: 1,
            leader_id: donor_id,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: if index_only {
                vec![KvLogEntry {
                    index: 2,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Delete {
                        key: "/restore/missing".into(),
                    }),
                    revision: KvRevision::ZERO,
                }]
            } else {
                Vec::new()
            },
            leader_commit: if index_only { 2 } else { 1 },
        };
        let store = paths.raft_store();
        if compact {
            let (outcome, _) = store
                .apply_append_entries_with_optional_snapshot_compact_and_publish(
                    &follower,
                    Some(installed),
                    append,
                )
                .unwrap();
            assert_eq!(
                outcome.read_state.applied_index,
                if index_only { 2 } else { 1 }
            );
            assert_eq!(outcome.read_state.revision, KvRevision(1));
        } else {
            let (outcome, _) = store
                .apply_append_entries_with_optional_snapshot_and_publish(
                    &follower,
                    Some(installed),
                    append,
                    |_| false,
                )
                .unwrap();
            assert_eq!(outcome.snapshot.revision, KvRevision(1));
            assert!(outcome.committed_events.is_empty());
        }
        assert_eq!(
            store.open_node(&follower).unwrap().applied_index(),
            if index_only { 2 } else { 1 }
        );
        let mut expected = vec![("snapshot", Some(KvRevision(1)), Some(1))];
        if index_only {
            expected.push(("delta", Some(KvRevision(1)), Some(2)));
        }
        assert_eq!(*captured.lock().unwrap(), expected);
    }

    #[test]
    fn pure_native_follower_restore_has_no_redundant_same_index_delta() {
        for compact in [false, true] {
            follower_restore_tail_observes_only_actual_applied_progress(compact, false);
        }
    }

    #[test]
    fn native_follower_restore_keeps_real_index_only_postinstall_progress() {
        for compact in [false, true] {
            follower_restore_tail_observes_only_actual_applied_progress(compact, true);
        }
    }

    #[test]
    fn compact_follower_without_snapshot_publishes_only_actual_native_progress() {
        let root = temp_raft_root("sinomo-kv-compact-follower-no-snapshot");
        let paths = ClusterKvPaths::new(&root);
        let follower = NodeId::from_legacy_named("compact_follower_no_snapshot").unwrap();
        let leader = NodeId::from_legacy_named("compact_follower_no_snapshot_leader").unwrap();
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = Arc::clone(&observed);
        let _subscription = subscribe_committed_observations(&paths, move |event| {
            let KvCommittedObservationValue::Delta(delta) = &event.value else {
                panic!("ordinary compact follower must not invent a snapshot or gap: {event:?}");
            };
            if delta.events.is_empty() {
                assert!(delta.final_key_states.is_empty());
            } else {
                assert_eq!(delta.events.len(), 1);
                assert_eq!(delta.final_key_states.len(), 1);
                assert_eq!(delta.events[0].key, "/compact/follower");
                let entry = delta.final_key_states[0].entry.as_ref().unwrap();
                assert_eq!(entry.key, "/compact/follower");
                assert_eq!(entry.value, b"value");
            }
            captured.lock().unwrap().push((
                event.previous_revision,
                event.revision,
                event.applied_index,
                delta.events.len(),
            ));
        });
        let store = paths.raft_store();
        let apply = |prev_log_index, entries: Vec<KvLogEntry>, leader_commit| {
            let (outcome, wrote) = store
                .apply_append_entries_with_optional_snapshot_compact_and_publish(
                    &follower,
                    None,
                    RaftAppendEntriesRequest {
                        writer_protocol: Default::default(),
                        term: 1,
                        leader_id: leader.clone(),
                        prev_log_index,
                        prev_log_term: if prev_log_index == 0 { 0 } else { 1 },
                        entries,
                        leader_commit,
                    },
                )
                .unwrap();
            assert!(outcome.response.success);
            assert!(outcome.restored_snapshot.is_none());
            assert!(outcome.restored_snapshot_applied_index.is_none());
            assert!(outcome.checkpoint_snapshot.is_none());
            assert!(
                !wrote,
                "ordinary compact append does not write a complete snapshot"
            );
            assert_eq!(outcome.read_state.applied_index, leader_commit);
            assert_eq!(outcome.read_state.revision, KvRevision(1));
        };
        apply(
            0,
            vec![KvLogEntry {
                index: 1,
                term: 1,
                request_id: KvRequestId::generate(),
                command: KvCommand::Op(KvOp::Put {
                    key: "/compact/follower".into(),
                    value: b"value".to_vec(),
                    lease_id: None,
                }),
                revision: KvRevision::ZERO,
            }],
            1,
        );
        assert_eq!(
            observed.lock().unwrap().as_slice(),
            &[(Some(KvRevision::ZERO), Some(KvRevision(1)), Some(1), 1),]
        );
        // Repeated real heartbeats have no committed effect and no publication.
        apply(1, Vec::new(), 1);
        apply(1, Vec::new(), 1);
        assert_eq!(observed.lock().unwrap().len(), 1);
        // A durable no-state command still advances the actual native index.
        apply(
            1,
            vec![KvLogEntry {
                index: 2,
                term: 1,
                request_id: KvRequestId::generate(),
                command: KvCommand::Op(KvOp::Delete {
                    key: "/compact/missing".into(),
                }),
                revision: KvRevision::ZERO,
            }],
            2,
        );
        apply(2, Vec::new(), 2);
        assert_eq!(
            observed.lock().unwrap().as_slice(),
            &[
                (Some(KvRevision::ZERO), Some(KvRevision(1)), Some(1), 1),
                (Some(KvRevision(1)), Some(KvRevision(1)), Some(2), 0),
            ]
        );
        let node = store.open_node(&follower).unwrap();
        assert_eq!(node.applied_index(), 2);
        assert_eq!(
            node.store().get("/compact/follower").unwrap().value,
            b"value"
        );
    }

    #[test]
    fn retained_failed_publication_result_resolves_gap_before_next_native_delta() {
        let root = temp_raft_root("sinomo-kv-retained-failed-publication");
        let paths = ClusterKvPaths::new(&root);
        let node = NodeId::from_legacy_named("node_retained_failed_publication").unwrap();
        let store = paths.raft_store();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = Arc::clone(&seen);
        let _subscription = subscribe_committed_observations(&paths, move |event| {
            observed.lock().unwrap().push((
                event.revision,
                matches!(event.value, KvCommittedObservationValue::Discontinuity(_)),
            ));
        });
        let put = |key: &str| {
            KvCommand::Op(KvOp::Put {
                key: key.into(),
                value: b"value".to_vec(),
                lease_id: None,
            })
        };
        let retained = store
            .append_command_with_response(&node, put("/retained/one"))
            .unwrap();
        std::fs::create_dir_all(&paths.snapshot).unwrap();
        assert!(store.publish_commit_result(&retained, |_| false).is_err());
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            &[(Some(KvRevision(1)), true)],
            "publication failure resolves its ordinal while the borrowed result remains alive"
        );
        std::fs::remove_dir(&paths.snapshot).unwrap();
        store
            .append_command_with_response_and_publish_report(&node, put("/retained/two"), |_| false)
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            &[(Some(KvRevision(1)), true), (Some(KvRevision(2)), false),]
        );
        assert!(retained.snapshot.get("/retained/one").is_some());
    }

    #[test]
    fn native_public_caller_receives_delivery_failure_and_retains_exact_committed_identity() {
        let root = temp_raft_root("sinomo-kv-native-public-delivery-failure");
        let paths = ClusterKvPaths::new(&root);
        let node = NodeId::from_legacy_named("node_native_public_delivery_failure").unwrap();
        let store = paths.raft_store();
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let panic_once = Arc::clone(&failed);
        let gap_received = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gap_seen = Arc::clone(&gap_received);
        let _subscription =
            subscribe_committed_observations(&paths, move |event| match &event.value {
                KvCommittedObservationValue::Delta(_)
                    if !panic_once.swap(true, Ordering::SeqCst) =>
                {
                    panic!("injected real native observer failure");
                }
                KvCommittedObservationValue::Discontinuity(
                    KvCommittedObservationDiscontinuity::SubscriberFailed { .. },
                ) => {
                    gap_seen.store(true, Ordering::SeqCst);
                }
                _ => {}
            });
        let command = KvCommand::Op(KvOp::Put {
            key: "/delivery/committed".into(),
            value: b"value".to_vec(),
            lease_id: None,
        });
        let error = store
            .append_command_with_response_and_publish_report(&node, command.clone(), |_| false)
            .unwrap_err();
        assert!(matches!(
            error,
            KvError::CommittedObservationDeliveryFailed {
                revision: Some(KvRevision(1)),
                applied_index: Some(1),
                failed_subscribers: 1,
            }
        ));
        assert!(gap_received.load(Ordering::SeqCst));
        let snapshot = store
            .open_node(&node)
            .unwrap()
            .store()
            .try_snapshot()
            .unwrap();
        assert!(snapshot.get("/delivery/committed").is_some());
        let record = snapshot.committed_requests.first().unwrap();
        let exact = KvCommandRequest::new(record.request_id.clone(), command);
        assert!(
            store
                .replay_request_if_committed(&node, &exact)
                .unwrap()
                .is_some(),
            "delivery failure does not erase the durable request identity"
        );
        store
            .append_command_with_response_and_publish_report(
                &node,
                KvCommand::Op(KvOp::Put {
                    key: "/delivery/next".into(),
                    value: b"next".to_vec(),
                    lease_id: None,
                }),
                |_| false,
            )
            .unwrap();
    }

    #[test]
    fn cluster_kv_raft_store_commits_semantic_no_effect_and_replays_exact_request() {
        let root = temp_raft_root("sinomo-kv-raft-store-command");
        let node_id = NodeId::from_legacy_named("node_raft_store_command").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let put = KvCommand::Op(KvOp::Put {
            key: "/raft-store/command".to_string(),
            value: b"value".to_vec(),
            lease_id: None,
        });

        let (committed, wrote_snapshot) = store
            .append_command_with_response_and_publish_report(&node_id, put.clone(), |_| false)
            .expect("append and commit");
        assert_eq!(committed.snapshot.revision, KvRevision(1));
        assert_eq!(committed.events.len(), 1);
        assert_eq!(committed.events[0].key, "/raft-store/command");
        assert!(committed.txn_response.is_none());
        assert!(wrote_snapshot);
        assert_eq!(
            read_cluster_kv_cached_snapshot(&paths)
                .expect("published command snapshot")
                .get("/raft-store/command")
                .expect("published command")
                .value,
            b"value".to_vec()
        );
        let hard_state = paths
            .raft_wal_paths(&node_id)
            .read_persisted_hard_state()
            .expect("read hard state after commit");
        assert_eq!(hard_state.commit_index, 1);

        let (no_effect_commit, no_effect_wrote_snapshot) = store
            .append_command_with_response_and_publish_report(&node_id, put.clone(), |_| false)
            .expect("append no-effect command");
        assert_eq!(no_effect_commit.snapshot.revision, KvRevision(1));
        assert!(no_effect_commit.events.is_empty());
        assert!(
            !no_effect_wrote_snapshot,
            "committed request-ledger churn must not rewrite an unchanged materialized read model"
        );
        let cached_after_no_effect = read_cluster_kv_cached_snapshot(&paths)
            .expect("cached snapshot after no-effect commit");
        assert_eq!(
            cached_after_no_effect
                .get("/raft-store/command")
                .expect("cached command after no-effect commit")
                .value,
            b"value".to_vec()
        );
        assert!(
            kv_snapshot_materialized_generation(&cached_after_no_effect)
                < kv_snapshot_materialized_generation(&no_effect_commit.snapshot),
            "the materialized read cache may retain stale request-ledger bookkeeping while Raft advances"
        );

        let exact_request = KvCommandRequest::new(KvRequestId::generate(), put);
        store
            .append_request_with_response(&node_id, exact_request.clone())
            .expect("commit stable no-effect request");
        let replay = store
            .append_request_uncommitted_or_replay(&node_id, exact_request)
            .expect("replay exact committed request");
        match replay {
            ClusterKvRaftUncommittedAppend::CommittedReplay { snapshot, record } => {
                assert_eq!(snapshot.revision, KvRevision(1));
                assert!(record.txn_response.is_none());
            }
            ClusterKvRaftUncommittedAppend::Appended(entry) => {
                panic!("expected exact replay, got entry {entry:?}");
            }
        }

        let append = store
            .append_command_uncommitted(
                &node_id,
                KvCommand::Op(KvOp::Put {
                    key: "/raft-store/pending".to_string(),
                    value: b"pending".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append uncommitted command");
        assert_eq!(append.index, 4);
        let (committed, wrote_snapshot) = store
            .commit_index_with_events_and_publish_report(&node_id, append.index, |_| false)
            .expect("commit uncommitted command");
        assert_eq!(committed.snapshot.revision, KvRevision(2));
        assert_eq!(committed.events.len(), 1);
        assert_eq!(committed.events[0].key, "/raft-store/pending");
        assert!(wrote_snapshot);
        assert_eq!(
            read_cluster_kv_cached_snapshot(&paths)
                .expect("published pending snapshot")
                .get("/raft-store/pending")
                .expect("published pending")
                .value,
            b"pending".to_vec()
        );
    }

    #[test]
    fn cluster_kv_raft_local_command_storage_appends_commits_and_preserves_on_cleanup() {
        let root = temp_raft_root("sinomo-kv-local-command-storage");
        let node_id = NodeId::from_legacy_named("node_kv_local_command_storage").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let wal_paths = paths.raft_wal_paths(&node_id);
        reset_resident_raft_open_counts_for_test(&wal_paths.root);
        let concurrent_operation_store = store.clone();
        let mut storage = ClusterKvRaftLocalCommandStorage::new(store, node_id.clone(), |_| false);

        let entry = match storage
            .append_uncommitted_or_replay(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/raft-local-storage/committed".to_string(),
                value: b"committed".to_vec(),
                lease_id: None,
            })))
            .expect("append command")
        {
            ClusterKvRaftUncommittedAppend::Appended(entry) => entry,
            ClusterKvRaftUncommittedAppend::CommittedReplay { .. } => {
                panic!("fresh request should append")
            }
        };
        let mut state = quorum_commit_test_state(
            &node_id,
            &NodeId::from_legacy_named("node_kv_local_command_storage_peer").expect("peer"),
        );
        state.members.truncate(1);
        let append_request = storage
            .build_cluster_raft_append_request_from_next_index(&state, entry.index)
            .expect("build append request from resident node");
        assert_eq!(append_request.append.entries, vec![entry.clone()]);
        let commit = storage
            .commit_index_with_events(entry.index)
            .expect("commit command");
        assert_eq!(commit.events.len(), 1);
        assert_eq!(storage.take_last_snapshot_publish_wrote(), Some(true));
        assert_eq!(
            read_cluster_kv_cached_snapshot(&paths)
                .expect("published snapshot")
                .get("/raft-local-storage/committed")
                .expect("committed key")
                .value,
            b"committed".to_vec()
        );

        let _ = storage
            .append_uncommitted_or_replay(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/raft-local-storage/discarded".to_string(),
                value: b"discarded".to_vec(),
                lease_id: None,
            })))
            .expect("append discarded command");
        let discarded = storage
            .discard_uncommitted_tail_and_clear_leader()
            .expect("discard tail");
        assert!(discarded.get("/raft-local-storage/discarded").is_none());
        assert_eq!(storage.take_last_snapshot_publish_wrote(), Some(false));

        let (operation_started_tx, operation_started_rx) = std::sync::mpsc::channel();
        let (operation_finished_tx, operation_finished_rx) = std::sync::mpsc::channel();
        let operation_node_id = node_id.clone();
        let concurrent_operation = std::thread::spawn(move || {
            operation_started_tx
                .send(())
                .expect("notify concurrent operation started");
            let leader = concurrent_operation_store
                .locked_known_leader_id(&operation_node_id)
                .expect("read leader after command session");
            operation_finished_tx
                .send(leader)
                .expect("report concurrent operation result");
        });
        operation_started_rx
            .recv()
            .expect("wait for concurrent operation attempt");
        assert_eq!(
            operation_finished_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("concurrent operation while command storage remains alive"),
            None,
            "a terminal command phase must release the broad operation permit"
        );

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (opened_tx, opened_rx) = std::sync::mpsc::channel();
        let reopen_node_id = node_id.clone();
        let reopen = std::thread::spawn(move || {
            started_tx.send(()).expect("notify reopen started");
            let reopened = DurableRaftKvNode::open_resident_inner(
                reopen_node_id,
                wal_paths,
                false,
                RAFT_NODE_LOCK_WAIT,
            )
            .expect("resident reopen after command session");
            opened_tx
                .send(reopened.last_log_index())
                .expect("report reopened log index");
        });
        started_rx.recv().expect("wait for reopen attempt");
        assert_eq!(
            opened_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("resident reopen while command storage remains alive"),
            2,
            "cleanup must return the resident owner with its pending entry intact"
        );
        drop(storage);
        concurrent_operation
            .join()
            .expect("join concurrent operation thread");
        reopen.join().expect("join reopen thread");
        let (cold_opens, warm_opens) =
            resident_raft_open_counts_for_test(&paths.raft_wal_paths(&node_id).root);
        assert_eq!(cold_opens, 1);
        assert!(
            warm_opens >= 2,
            "post-phase operations must reuse the decoded resident node without replay"
        );
    }

    #[test]
    fn pending_proposal_rejects_apply_and_preserves_newer_leadership() {
        let root = temp_raft_root("sinomo-kv-pending-proposal-newer-leadership");
        let node_id =
            NodeId::from_legacy_named("node_pending_proposal_newer_leadership").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 4)
            .expect("establish proposal leadership");
        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let pending = storage
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/proposal/stale-leadership".to_string(),
                value: b"must-not-apply".to_vec(),
                lease_id: None,
            })))
            .expect("append pending proposal");
        storage.release_session_for_quorum();

        store
            .locked_observe_term_compact(&node_id, pending.term.saturating_add(1))
            .expect("observe newer term during quorum wait");
        assert!(matches!(
            storage.commit_index_compact(pending.index),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        storage
            .discard_uncommitted_tail_and_clear_leader_compact()
            .expect("stale proposal cleanup");

        let node = store.open_node(&node_id).expect("inspect newer leadership");
        assert_eq!(node.hard_state().current_term, pending.term + 1);
        assert_eq!(node.hard_state().leader_id, None);
        assert_eq!(node.log_entry_at(pending.index), Some(&pending));
        assert!(node.store().get("/proposal/stale-leadership").is_none());
    }

    #[test]
    fn ambiguous_proposal_survives_replay_retry_and_newer_proposal_cleanup() {
        let root = temp_raft_root("sinomo-kv-ambiguous-proposal-retry");
        let node_id = NodeId::from_legacy_named("node_ambiguous_proposal_retry").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 11)
            .expect("establish proposal leadership");
        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/proposal/ambiguous".to_string(),
            value: b"preserve".to_vec(),
            lease_id: None,
        }));
        let pending = storage
            .append_uncommitted(request.clone())
            .expect("append ambiguous proposal");
        storage.release_session_for_quorum();
        storage
            .step_down_preserving_pending_entry()
            .expect("step down without truncating ambiguous proposal");

        assert_eq!(
            storage
                .replay_record_if_committed(&request)
                .expect("observational exact replay"),
            None
        );
        assert!(matches!(
            storage.append_uncommitted(KvCommandRequest::generated(KvCommand::Barrier)),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        storage.release_session_for_quorum();
        {
            let node = store
                .open_node(&node_id)
                .expect("inspect preserved proposal");
            assert_eq!(node.log_entry_at(pending.index), Some(&pending));
            assert_eq!(node.last_log_index(), pending.index);
            assert_eq!(node.hard_state().leader_id, None);
        }

        store
            .set_leader_compact(&node_id, pending.term.saturating_add(1))
            .expect("re-elect local node in a newer term");
        let newer = storage
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Barrier))
            .expect("newer-term leader appends after ambiguous proposal");
        assert_eq!(newer.index, pending.index + 1);
        storage
            .discard_uncommitted_tail_and_clear_leader_compact()
            .expect("preserve both pending proposals on failure cleanup");

        assert_eq!(
            storage
                .replay_record_if_committed(&request)
                .expect("retry replay after newer cleanup"),
            None
        );
        storage.release_session_for_quorum();
        let node = store.open_node(&node_id).expect("inspect retry-safe log");
        assert_eq!(node.log_entry_at(pending.index), Some(&pending));
        assert_eq!(node.log_entry_at(newer.index), Some(&newer));
        assert_eq!(node.last_log_index(), newer.index);
        assert!(node.store().get("/proposal/ambiguous").is_none());
    }

    #[test]
    fn fresh_session_preflights_proposal_after_inherited_unapplied_suffix() {
        let root = temp_raft_root("sinomo-kv-inherited-suffix-preflight");
        let node_id = NodeId::from_legacy_named("node_inherited_suffix_preflight").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        let lease_id = LeaseId(73);
        store
            .set_leader_compact(&node_id, 23)
            .expect("establish initial leadership");

        let mut first_session = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let grant = first_session
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(
                KvOp::LeaseGrant {
                    lease_id,
                    ttl_ticks: 100,
                },
            )))
            .expect("append lease grant");
        first_session
            .commit_index_compact(grant.index)
            .expect("commit lease grant");
        let revoke = first_session
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(
                KvOp::LeaseRevoke { lease_id },
            )))
            .expect("append ambiguous lease revoke");
        first_session.release_session_for_quorum();
        first_session
            .step_down_preserving_pending_entry()
            .expect("preserve ambiguous revoke while stepping down");
        drop(first_session);

        store
            .set_leader_compact(&node_id, revoke.term.saturating_add(1))
            .expect("re-elect local node in a newer term");
        let mut fresh_session = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let error = fresh_session
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/proposal/inherited-lease".to_string(),
                value: b"must-not-append".to_vec(),
                lease_id: Some(lease_id),
            })))
            .expect_err("candidate must be checked after the inherited revoke");
        assert_eq!(error, KvError::UnknownLease { lease_id });
        fresh_session.release_session_for_quorum();

        let node = store.open_node(&node_id).expect("inspect inherited suffix");
        assert_eq!(node.applied_index(), grant.index);
        assert_eq!(node.last_log_index(), revoke.index);
        assert_eq!(node.log_entry_at(revoke.index), Some(&revoke));
        assert!(node.store().get("/proposal/inherited-lease").is_none());
    }

    #[test]
    fn failed_ambiguous_step_down_retains_pending_identity_and_log_slot() {
        let root = temp_raft_root("sinomo-kv-ambiguous-step-down-failure");
        let node_id = NodeId::from_legacy_named("node_ambiguous_step_down_failure").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 19)
            .expect("establish proposal leadership");
        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let pending = storage
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Barrier))
            .expect("append ambiguous proposal");
        storage.release_session_for_quorum();

        let wal_paths = paths.raft_wal_paths(&node_id);
        let hard_state_backup = wal_paths.root.join("hard-state.sobj.test-backup");
        std::fs::rename(&wal_paths.hard_state, &hard_state_backup).expect("move hard state aside");
        std::fs::create_dir(&wal_paths.hard_state).expect("block hard-state replacement");
        let error = storage
            .step_down_preserving_pending_entry()
            .expect_err("hard-state failure must surface");
        assert!(error.to_string().contains("hard-state.sobj"));
        std::fs::remove_dir(&wal_paths.hard_state).expect("remove hard-state blocker");
        std::fs::rename(&hard_state_backup, &wal_paths.hard_state).expect("restore hard state");
        assert!(matches!(
            storage.append_uncommitted(KvCommandRequest::generated(KvCommand::Barrier)),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        storage.release_session_for_quorum();

        let node = store.open_node(&node_id).expect("inspect preserved entry");
        assert_eq!(node.log_entry_at(pending.index), Some(&pending));
        assert_eq!(node.last_log_index(), pending.index);
        assert_eq!(node.hard_state().leader_id.as_ref(), Some(&node_id));
    }

    #[test]
    fn pending_proposal_rejects_replaced_log_slot_without_rolling_it_back() {
        let root = temp_raft_root("sinomo-kv-pending-proposal-replaced-log");
        let node_id =
            NodeId::from_legacy_named("node_pending_proposal_replaced_log").expect("node");
        let replacement_leader =
            NodeId::from_legacy_named("node_pending_proposal_replacement_leader")
                .expect("replacement leader");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 8)
            .expect("establish proposal leadership");
        let mut storage = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let pending = storage
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/proposal/replaced".to_string(),
                value: b"old".to_vec(),
                lease_id: None,
            })))
            .expect("append pending proposal");
        storage.release_session_for_quorum();

        let replacement_request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/proposal/replaced".to_string(),
            value: b"new".to_vec(),
            lease_id: None,
        }));
        let replacement = KvLogEntry {
            index: pending.index,
            term: pending.term.saturating_add(1),
            request_id: replacement_request.request_id,
            command: replacement_request.command,
            revision: KvRevision::ZERO,
        };
        {
            let _operation = store.lock_operation().expect("lock incoming append");
            let outcome = store
                .apply_append_entries_with_optional_snapshot_compact(
                    &node_id,
                    None,
                    RaftAppendEntriesRequest {
                        writer_protocol: Default::default(),
                        term: replacement.term,
                        leader_id: replacement_leader.clone(),
                        prev_log_index: pending.index.saturating_sub(1),
                        prev_log_term: 0,
                        entries: vec![replacement.clone()],
                        leader_commit: pending.index.saturating_sub(1),
                    },
                )
                .expect("apply replacement append");
            assert!(outcome.response.success);
        }

        assert!(matches!(
            storage.commit_index_compact(pending.index),
            Err(KvError::AuthorityUnavailable { .. })
        ));
        storage
            .discard_uncommitted_tail_and_clear_leader_compact()
            .expect("stale proposal cleanup");

        let node = store.open_node(&node_id).expect("inspect replacement");
        assert_eq!(node.hard_state().current_term, replacement.term);
        assert_eq!(
            node.hard_state().leader_id.as_ref(),
            Some(&replacement_leader)
        );
        assert_eq!(node.log_entry_at(replacement.index), Some(&replacement));
        assert!(node.store().get("/proposal/replaced").is_none());
    }

    #[test]
    fn compact_commit_and_raft_metadata_updates_do_not_build_complete_snapshot() {
        let root = temp_raft_root("sinomo-kv-compact-production-no-full-snapshot");
        let node_id =
            NodeId::from_legacy_named("node_compact_production_no_snapshot").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let mut storage = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        reset_complete_snapshot_materializations_for_test();
        for index in 0..128_u64 {
            let entry = storage
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: format!("/config/compact-critical/{index:03}"),
                    value: index.to_le_bytes().to_vec(),
                    lease_id: None,
                })))
                .expect("append critical command");
            let committed = storage
                .commit_index_compact(entry.index)
                .expect("commit compact command");
            assert!(committed.checkpoint_snapshot.is_none());
            storage.release_session_after_commit();
            ClusterKvRaftCommandStorage::publish_cluster_raft_post_commit_observations(
                &mut storage,
                Some(&committed),
            )
            .expect("publish bounded post-commit observations");
        }
        assert_eq!(
            complete_snapshot_materializations_for_test(),
            0,
            "100+ ordinary critical commits must remain proportional to their deltas"
        );
        assert!(
            !paths.snapshot.exists(),
            "ordinary compact commits must not publish the observational snapshot"
        );

        storage
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Barrier))
            .expect("append uncommitted barrier");
        reset_complete_snapshot_materializations_for_test();
        storage
            .discard_uncommitted_tail_and_clear_leader_compact()
            .expect("discard compact tail");
        storage.observe_term(7).expect("observe compact term");
        assert_eq!(
            complete_snapshot_materializations_for_test(),
            0,
            "failure cleanup and hard-state changes must not project the keyspace"
        );
        drop(storage);

        reset_complete_snapshot_materializations_for_test();
        store
            .set_leader_compact(&node_id, 8)
            .expect("set compact leader");
        store
            .clear_leader_compact(&node_id)
            .expect("clear compact leader");
        assert_eq!(
            complete_snapshot_materializations_for_test(),
            0,
            "leader metadata updates must remain hard-state-only"
        );
    }

    #[test]
    fn exact_replay_never_materializes_or_publishes_critical_projection() {
        let root = temp_raft_root("sinomo-kv-replay-skips-critical-projection");
        let node_id =
            NodeId::from_legacy_named("node_replay_skips_critical_projection").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let mut storage = ClusterKvRaftLocalCommandStorage::new(
            store,
            node_id,
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let request = KvCommandRequest::new(
            KvRequestId::generate(),
            KvCommand::Op(KvOp::Put {
                key: "/config/replay-projection".to_string(),
                value: b"durable".to_vec(),
                lease_id: None,
            }),
        );
        let entry = storage
            .append_uncommitted(request.clone())
            .expect("append critical command");

        std::fs::create_dir_all(&paths.snapshot)
            .expect("block materialized snapshot publication with a directory");
        reset_complete_snapshot_materializations_for_test();
        let commit = storage
            .commit_index_compact(entry.index)
            .expect("durable apply must ignore the observational projection");
        storage.release_session_after_commit();
        ClusterKvRaftCommandStorage::publish_cluster_raft_post_commit_observations(
            &mut storage,
            Some(&commit),
        )
        .expect("ordinary post-commit observations must not touch the projection");
        assert_eq!(
            storage
                .read_index_entry("/config/replay-projection")
                .expect("read durable resident value")
                .expect("durable value")
                .value,
            b"durable"
        );

        let replay = storage
            .replay_record_if_committed(&request)
            .expect("exact replay")
            .expect("committed record");
        ClusterKvRaftCommandStorage::publish_cluster_raft_post_commit_observations(
            &mut storage,
            None,
        )
        .expect("exact replay has no projection publication");
        assert_eq!(replay.request_id, request.request_id);
        assert_eq!(
            complete_snapshot_materializations_for_test(),
            0,
            "commit and exact replay must not build a complete snapshot"
        );
        assert!(
            paths.snapshot.is_dir(),
            "the blocked projection was untouched"
        );
        std::fs::remove_dir(&paths.snapshot).expect("remove projection sentinel");
    }

    #[test]
    fn unapplied_cluster_raft_config_change_fences_later_proposals() {
        let root = temp_raft_root("sinomo-kv-pending-conf-index");
        let node_id = NodeId::from_legacy_named("node_pending_conf_index").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths,
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        store
            .set_leader_compact(&node_id, 7)
            .expect("establish local leader");
        for index in 0..MAX_CLUSTER_KV_UNCOMMITTED_ENTRIES.saturating_sub(1) {
            let mut proposal = ClusterKvRaftLocalCommandStorage::new(
                store.clone(),
                node_id.clone(),
                cluster_kv_key_can_defer_materialized_snapshot,
            );
            proposal
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: format!("/pipeline/before-membership/{index:04}"),
                    value: b"bounded".to_vec(),
                    lease_id: None,
                })))
                .expect("fill mutation quota up to its membership slot");
            proposal.release_session_for_quorum();
        }
        let mut membership = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let config_entry = membership
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: cluster_kv_raft_config_key(),
                value: b"pending-membership".to_vec(),
                lease_id: None,
            })))
            .expect("append membership change as the final mutation-quota entry");
        assert_eq!(
            config_entry.index,
            MAX_CLUSTER_KV_UNCOMMITTED_ENTRIES as u64
        );
        membership.release_session_for_quorum();

        let mut later = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let error = later
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                key: "/config/must-wait-for-membership".to_string(),
                value: b"blocked".to_vec(),
                lease_id: None,
            })))
            .expect_err("a proposal behind an unapplied membership change must be fenced");
        assert!(matches!(
            error,
            KvError::AuthorityUnavailable { detail }
                if detail.contains("unapplied cluster membership change")
        ));
        assert_eq!(
            later.last_log_index().expect("read retained log tail"),
            config_entry.index,
            "the fenced proposal must not append behind the membership change"
        );
        later.release_session_for_quorum();

        store
            .set_leader_compact(&node_id, 8)
            .expect("elect a newer-term local leader");
        let mut recovery = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let barrier = recovery
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Barrier))
            .expect("one current-term barrier must remain available behind old-term config");
        assert_eq!(
            barrier.index,
            MAX_CLUSTER_KV_UNCOMMITTED_ENTRIES as u64 + 1,
            "the current-term no-op remains available beyond the mutation quota"
        );
        recovery.release_session_for_quorum();

        let mut duplicate = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let error = duplicate
            .append_uncommitted(KvCommandRequest::generated(KvCommand::Barrier))
            .expect_err("a second uncommitted barrier in one term must be fenced");
        assert!(matches!(
            error,
            KvError::AuthorityUnavailable { detail }
                if detail.contains("duplicate uncommitted Raft recovery barrier")
        ));
        duplicate.release_session_for_quorum();

        let mut finalize = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        finalize
            .commit_index_compact(barrier.index)
            .expect("current-term barrier commits inherited membership prefix");
        finalize.release_session_after_commit();
        let node = store.open_node(&node_id).expect("inspect recovered prefix");
        assert_eq!(node.applied_index(), barrier.index);
    }

    #[test]
    fn recovery_barrier_preflight_rejects_stale_and_conflicting_request_ids() {
        let root = temp_raft_root("sinomo-kv-recovery-barrier-identity");
        let node_id = NodeId::from_legacy_named("node_recovery_barrier_identity").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths,
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        store
            .set_leader_compact(&node_id, 7)
            .expect("establish initial leader");
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let mut initial = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let original = initial
            .append_uncommitted(request.clone())
            .expect("append old-term barrier");
        initial.release_session_for_quorum();

        store
            .set_leader_compact(&node_id, 8)
            .expect("elect newer-term leader");
        let mut retry = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        assert!(matches!(
            retry.append_uncommitted(request.clone()),
            Err(KvError::AuthorityUnavailable { detail })
                if detail.contains("already has an uncommitted entry")
        ));
        retry.release_session_for_quorum();

        let mut conflict = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        assert!(matches!(
            conflict.append_uncommitted(KvCommandRequest::new(
                request.request_id,
                KvCommand::Op(KvOp::Put {
                    key: "/pipeline/conflicting-barrier-id".to_string(),
                    value: b"conflict".to_vec(),
                    lease_id: None,
                }),
            )),
            Err(KvError::RequestIdConflict { .. })
        ));
        conflict.release_session_for_quorum();

        let node = store
            .open_node(&node_id)
            .expect("inspect retained identity");
        assert_eq!(node.last_log_index(), original.index);
        assert_eq!(node.log_entry_at(original.index), Some(&original));
    }

    #[test]
    fn restarted_storage_discovers_and_adopts_exact_pending_barrier() {
        let root = temp_raft_root("sinomo-kv-restart-barrier-adoption");
        let node_id = NodeId::from_legacy_named("node_restart_barrier_adoption").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = paths.raft_store();
        store
            .set_leader_compact(&node_id, 17)
            .expect("establish leader");
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let mut original_session = paths.local_raft_command_storage(node_id.clone(), |_| false);
        let original = original_session
            .append_uncommitted(request.clone())
            .expect("append cold-read barrier");
        original_session.release_session_for_quorum();
        drop(original_session);

        let mut restarted = paths.local_raft_command_storage(node_id.clone(), |_| false);
        assert_eq!(
            restarted
                .pending_current_term_barrier()
                .expect("discover durable pending barrier"),
            Some(original.clone())
        );
        restarted.release_session_for_quorum();

        let adopted = restarted
            .append_uncommitted(request)
            .expect("adopt exact durable barrier identity");
        assert_eq!(adopted, original);
        restarted.release_session_for_quorum();
        let node = store.open_node(&node_id).expect("inspect adopted barrier");
        assert_eq!(node.last_log_index(), original.index);
        assert_eq!(node.log_entry_at(original.index), Some(&original));
    }

    #[test]
    fn follower_fences_uncommitted_multi_config_but_accepts_committed_catch_up() {
        let entry = |index: u64, value: &[u8]| KvLogEntry {
            index,
            term: 7,
            request_id: KvRequestId::generate(),
            command: KvCommand::Op(KvOp::Put {
                key: cluster_kv_raft_config_key(),
                value: value.to_vec(),
                lease_id: None,
            }),
            revision: KvRevision::ZERO,
        };
        let first = entry(1, b"config-one");
        let second = entry(2, b"config-two");

        let leader_id = NodeId::from_legacy_named("node_multi_config_leader").expect("leader");
        let mut follower = ReplicatedKvNode::empty();
        assert!(matches!(
            follower.prepare_append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 7,
                leader_id: leader_id.clone(),
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![first.clone(), second.clone()],
                leader_commit: 0,
            }),
            Err(KvError::InvalidRaftConfigTransition { detail })
                if detail.contains("multiple uncommitted cluster membership changes")
        ));
        assert!(follower.log.is_empty(), "follower rejection is atomic");

        let mut catch_up = ReplicatedKvNode::empty();
        let response = catch_up
            .handle_append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 7,
                leader_id,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![first.clone(), second.clone()],
                leader_commit: 2,
            })
            .expect("lagging follower accepts sequentially committed config prefix");
        assert!(response.response.success);
        assert_eq!(catch_up.applied_index, 2);
        assert_eq!(
            catch_up
                .store
                .get(&cluster_kv_raft_config_key())
                .unwrap()
                .value,
            b"config-two"
        );

        let mut restored = ReplicatedKvNode::empty();
        restored.hard_state.leader_id =
            Some(NodeId::from_legacy_named("node_stale_multi_config_leader").expect("leader"));
        assert!(
            !restored.load_persisted_entries(vec![first.clone(), second.clone()]),
            "restore preserves both identities for Raft reconciliation"
        );
        assert_eq!(restored.log, vec![first, second]);
        assert!(
            restored.hard_state.leader_id.is_none(),
            "inconsistent restored suffix must disable local leadership"
        );
    }

    #[test]
    fn uncommitted_pipeline_cap_rejects_before_append_and_records_definite_outcome() {
        let root = temp_raft_root("sinomo-kv-uncommitted-pipeline-cap");
        let node_id = NodeId::from_legacy_named("node_uncommitted_pipeline_cap").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        store
            .set_leader_compact(&node_id, 7)
            .expect("establish local leader");

        for index in 0..MAX_CLUSTER_KV_UNCOMMITTED_ENTRIES {
            let mut proposal = ClusterKvRaftLocalCommandStorage::new(
                store.clone(),
                node_id.clone(),
                cluster_kv_key_can_defer_materialized_snapshot,
            );
            proposal
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: format!("/pipeline/capped/{index:04}"),
                    value: b"bounded".to_vec(),
                    lease_id: None,
                })))
                .expect("append within bounded uncommitted suffix");
            proposal.release_session_for_quorum();
        }

        let rejected = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/pipeline/capped/overflow".to_string(),
            value: b"must-not-append".to_vec(),
            lease_id: None,
        }));
        let rejected_id = rejected.request_id.clone();
        let mut overflow = ClusterKvRaftLocalCommandStorage::new(
            store,
            node_id,
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let error = overflow
            .append_uncommitted(rejected)
            .expect_err("uncommitted suffix cap must reject before append");
        assert!(matches!(
            error,
            KvError::ResourceExhausted { operation, .. }
                if operation.contains("uncommitted Raft entry count")
        ));
        assert_eq!(
            overflow.last_log_index().expect("read bounded tail"),
            MAX_CLUSTER_KV_UNCOMMITTED_ENTRIES as u64
        );
        assert!(matches!(
            read_cluster_kv_request_attempt(&paths, &rejected_id)
                .expect("read rejected request attempt"),
            Some(KvRequestOutcome::RejectedBeforeCommit { .. })
        ));
    }

    #[test]
    fn pipelined_point_and_cas_preflight_never_clone_the_complete_store() {
        let node_id = NodeId::from_legacy_named("node_bounded_pipeline_preflight").expect("node");
        let mut node = ReplicatedKvNode::empty();
        node.hard_state.current_term = 7;
        node.hard_state.leader_id = Some(node_id);
        for index in 0..8_192_u64 {
            node.store
                .put(
                    format!("/large-unrelated-base/{index:05}"),
                    b"unrelated".to_vec(),
                    None,
                )
                .expect("seed unrelated base key");
        }
        let first_request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/pipeline/cas-source".to_string(),
            value: b"source".to_vec(),
            lease_id: None,
        }));
        let first = KvLogEntry {
            index: 1,
            term: 7,
            request_id: first_request.request_id,
            command: first_request.command,
            revision: KvRevision::ZERO,
        };
        node.append_entries(vec![first.clone()])
            .expect("append first point mutation");

        let expected_revision = node.store.revision().next();
        let second_request = KvCommandRequest::generated(KvCommand::Txn(KvTxn {
            compares: vec![
                KvCompare::ValueEquals {
                    key: "/pipeline/cas-source".to_string(),
                    value: b"source".to_vec(),
                },
                KvCompare::VersionEquals {
                    key: "/pipeline/cas-source".to_string(),
                    version: KvVersion(1),
                },
                KvCompare::ModifyRevisionEquals {
                    key: "/pipeline/cas-source".to_string(),
                    revision: expected_revision,
                },
                KvCompare::CreateRevisionEquals {
                    key: "/pipeline/cas-source".to_string(),
                    revision: expected_revision,
                },
            ],
            success: vec![KvOp::Put {
                key: "/pipeline/cas-result".to_string(),
                value: b"success".to_vec(),
                lease_id: None,
            }],
            failure: vec![KvOp::Put {
                key: "/pipeline/cas-result".to_string(),
                value: b"failure".to_vec(),
                lease_id: None,
            }],
        }));
        reset_in_process_store_clones_for_test();
        node.preflight_local_append_request(7, &second_request)
            .expect("state-independent CAS branches pipeline behind point put");
        assert_eq!(
            in_process_store_clones_for_test(),
            0,
            "proposal preflight must not clone unrelated KV state"
        );

        let second = KvLogEntry {
            index: 2,
            term: 7,
            request_id: second_request.request_id,
            command: second_request.command,
            revision: KvRevision::ZERO,
        };
        node.append_entries(vec![second])
            .expect("append pipelined CAS");
        reset_in_process_store_clones_for_test();
        node.commit_to(2).expect("commit pipelined prefix");
        assert_eq!(
            in_process_store_clones_for_test(),
            0,
            "multi-entry commit preflight must not clone unrelated KV state"
        );
        assert_eq!(
            node.store
                .get("/pipeline/cas-result")
                .map(|entry| entry.value.as_slice()),
            Some(b"success".as_slice())
        );
        assert!(
            node.txn_responses
                .get(2)
                .is_some_and(|response| response.succeeded)
        );
    }

    #[test]
    fn pipelined_overlay_tracks_lease_grant_and_base_plus_touched_prefix_delete() {
        let mut lease_node = ReplicatedKvNode::empty();
        let lease_id = LeaseId(991);
        let grant = KvCommandRequest::generated(KvCommand::Op(KvOp::LeaseGrant {
            lease_id,
            ttl_ticks: 100,
        }));
        lease_node
            .append_entries(vec![KvLogEntry {
                index: 1,
                term: 3,
                request_id: grant.request_id,
                command: grant.command,
                revision: KvRevision::ZERO,
            }])
            .expect("append pending lease grant");
        lease_node
            .preflight_local_append_request(
                3,
                &KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: "/pipeline/leased-after-grant".to_string(),
                    value: b"valid".to_vec(),
                    lease_id: Some(lease_id),
                })),
            )
            .expect("leased put observes inherited grant through overlay");

        let mut prefix_node = ReplicatedKvNode::empty();
        prefix_node
            .store
            .put("/pipeline/delete/base", b"base".to_vec(), None)
            .expect("seed base prefix key");
        let touched = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/pipeline/delete/touched".to_string(),
            value: b"touched".to_vec(),
            lease_id: None,
        }));
        prefix_node
            .append_entries(vec![KvLogEntry {
                index: 1,
                term: 3,
                request_id: touched.request_id,
                command: touched.command,
                revision: KvRevision::ZERO,
            }])
            .expect("append touched prefix key");
        let delete = KvCommandRequest::generated(KvCommand::Op(KvOp::DeletePrefix {
            prefix: "/pipeline/delete/".to_string(),
        }));
        prefix_node
            .preflight_local_append_request(3, &delete)
            .expect("prefix delete counts base and touched overlay keys");
        prefix_node
            .append_entries(vec![KvLogEntry {
                index: 2,
                term: 3,
                request_id: delete.request_id,
                command: delete.command,
                revision: KvRevision::ZERO,
            }])
            .expect("append prefix delete");
        prefix_node.commit_to(2).expect("commit overlay prefix");
        assert!(prefix_node.store.get("/pipeline/delete/base").is_none());
        assert!(prefix_node.store.get("/pipeline/delete/touched").is_none());
    }

    #[test]
    fn pipelined_overlay_resets_mutation_budget_for_each_command() {
        let mut node = ReplicatedKvNode::empty();
        let full_budget_txn = |prefix: &str| {
            KvCommandRequest::generated(KvCommand::Txn(KvTxn {
                compares: Vec::new(),
                success: (0..MAX_KV_MUTATION_EVENTS_PER_COMMAND)
                    .map(|index| KvOp::Put {
                        key: format!("{prefix}/{index:04}"),
                        value: b"value".to_vec(),
                        lease_id: None,
                    })
                    .collect(),
                failure: Vec::new(),
            }))
        };
        let first = full_budget_txn("/pipeline/budget/first");
        node.append_entries(vec![KvLogEntry {
            index: 1,
            term: 5,
            request_id: first.request_id,
            command: first.command,
            revision: KvRevision::ZERO,
        }])
        .expect("append first full-budget command");
        let second = full_budget_txn("/pipeline/budget/second");

        node.preflight_local_append_request(5, &second)
            .expect("the second command receives an independent mutation budget");
    }

    #[test]
    fn pipelined_overlay_enforces_delete_prefix_limit_across_base_and_touched_keys() {
        let mut node = ReplicatedKvNode::empty();
        put_test_prefix_keys(
            &mut node.store,
            "/pipeline/delete-limit/",
            MAX_DELETE_PREFIX_KEYS,
        );
        let touched = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/pipeline/delete-limit/touched".to_string(),
            value: b"pending".to_vec(),
            lease_id: None,
        }));
        node.append_entries(vec![KvLogEntry {
            index: 1,
            term: 5,
            request_id: touched.request_id,
            command: touched.command,
            revision: KvRevision::ZERO,
        }])
        .expect("append touched key above base limit");
        let delete = KvCommandRequest::generated(KvCommand::Op(KvOp::DeletePrefix {
            prefix: "/pipeline/delete-limit/".to_string(),
        }));

        assert_eq!(
            node.preflight_local_append_request(5, &delete)
                .expect_err("base plus touched key exceeds the per-command limit"),
            KvError::DeletePrefixLimit {
                prefix: "/pipeline/delete-limit/".to_string(),
                observed_keys: MAX_DELETE_PREFIX_KEYS + 1,
                max_keys: MAX_DELETE_PREFIX_KEYS,
            }
        );
    }

    #[test]
    fn pending_request_identity_distinguishes_exact_retry_from_conflicting_digest() {
        let mut node = ReplicatedKvNode::empty();
        let request = KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
            key: "/pipeline/request-id".to_string(),
            value: b"original".to_vec(),
            lease_id: None,
        }));
        node.append_entries(vec![KvLogEntry {
            index: 1,
            term: 5,
            request_id: request.request_id.clone(),
            command: request.command.clone(),
            revision: KvRevision::ZERO,
        }])
        .expect("append pending request");

        assert!(matches!(
            node.preflight_local_append_request(5, &request),
            Err(KvError::AuthorityUnavailable { detail })
                if detail.contains("already has an uncommitted entry")
        ));
        let conflict = KvCommandRequest::new(
            request.request_id,
            KvCommand::Op(KvOp::Put {
                key: "/pipeline/request-id".to_string(),
                value: b"conflict".to_vec(),
                lease_id: None,
            }),
        );
        assert!(matches!(
            node.preflight_local_append_request(5, &conflict),
            Err(KvError::RequestIdConflict { .. })
        ));
    }

    #[test]
    fn post_commit_materialized_write_does_not_block_read_index_storage_admission() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        let root = temp_raft_root("sinomo-kv-post-commit-publish-read-index");
        let node_id =
            NodeId::from_legacy_named("node_post_commit_publish_read_index").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: 1,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let key = "/config/post-commit-publish";
        let mut storage = ClusterKvRaftLocalCommandStorage::new(
            store.clone(),
            node_id.clone(),
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let mut checkpoint_commit = None;
        for index in 0..=RAFT_COMPACTION_RETAINED_ENTRIES.saturating_mul(2) {
            let entry = storage
                .append_uncommitted(KvCommandRequest::generated(KvCommand::Op(KvOp::Put {
                    key: if index == 0 {
                        key.to_string()
                    } else {
                        format!("/config/post-commit-publish/{index:04}")
                    },
                    value: b"committed".to_vec(),
                    lease_id: None,
                })))
                .expect("append critical command");
            let commit = storage
                .commit_index_compact(entry.index)
                .expect("commit critical command");
            storage.release_session_after_commit();
            if commit.checkpoint_snapshot.is_some() {
                checkpoint_commit = Some(commit);
                break;
            }
            ClusterKvRaftCommandStorage::publish_cluster_raft_post_commit_observations(
                &mut storage,
                Some(&commit),
            )
            .expect("publish bounded observations before checkpoint");
        }
        let commit = checkpoint_commit.expect("cross periodic Raft checkpoint watermark");

        let compared = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        install_materialized_cache_raft_write_pause_for_test(
            paths.snapshot.clone(),
            Arc::clone(&compared),
            Arc::clone(&resume),
        );
        let publisher = std::thread::spawn(move || {
            ClusterKvRaftCommandStorage::publish_cluster_raft_post_commit_observations(
                &mut storage,
                Some(&commit),
            )
        });
        compared.wait();

        let reader_store = store.clone();
        let reader_node_id = node_id.clone();
        let (read_tx, read_rx) = std::sync::mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            let mut reader = ClusterKvRaftLocalCommandStorage::new(
                reader_store,
                reader_node_id,
                cluster_kv_key_can_defer_materialized_snapshot,
            );
            read_tx
                .send(reader.read_index_entry(key))
                .expect("report ReadIndex admission");
        });
        let read_while_publish_blocked = read_rx.recv_timeout(Duration::from_millis(500));

        resume.wait();
        publisher
            .join()
            .expect("join materialized publisher")
            .expect("publish materialized projection");
        reader.join().expect("join ReadIndex reader");
        clear_materialized_cache_raft_write_pause_for_test(&paths.snapshot);

        let read = read_while_publish_blocked
            .expect("ReadIndex storage admission must not wait for materialized publication")
            .expect("read committed entry")
            .expect("committed entry");
        assert_eq!(read.value, b"committed".to_vec());
    }

    #[test]
    fn leader_request_outcome_lookup_reads_resident_retention_indexes_without_snapshot() {
        let root = temp_raft_root("sinomo-kv-request-outcome-resident-read");
        let node_id =
            NodeId::from_legacy_named("node_request_outcome_resident_read").expect("node");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths,
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        store
            .set_leader_compact(&node_id, 1)
            .expect("establish local leader");
        let mut storage = ClusterKvRaftLocalCommandStorage::new(
            store,
            node_id,
            cluster_kv_key_can_defer_materialized_snapshot,
        );
        let request = KvCommandRequest::generated(KvCommand::Barrier);
        let request_id = request.request_id.clone();
        let entry = storage
            .append_uncommitted(request)
            .expect("append retained request");
        storage
            .commit_index_compact(entry.index)
            .expect("commit retained request");

        reset_complete_snapshot_materializations_for_test();
        assert!(matches!(
            storage
                .read_index_request_outcome(&request_id)
                .expect("read committed request outcome"),
            Some(KvRequestOutcome::Committed(record)) if record.request_id == request_id
        ));
        assert_eq!(
            storage
                .read_index_request_outcome(&KvRequestId::generate())
                .expect("read missing request outcome"),
            None
        );
        assert_eq!(
            complete_snapshot_materializations_for_test(),
            0,
            "leader request-outcome reads must not project the complete KV store"
        );
    }

    #[test]
    fn cluster_kv_raft_store_builds_append_request_from_retained_tail() {
        let root = temp_raft_root("sinomo-kv-raft-store-append-request-tail");
        let node_id = NodeId::from_legacy_named("node_raft_store_append_request").expect("node");
        let leader_id =
            NodeId::from_legacy_named("node_raft_store_append_request_leader").expect("leader");
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let mut node = DurableRaftKvNode::open(node_id.clone(), paths.raft_wal_paths(&node_id))
            .expect("open node");
        for index in 1..=400u64 {
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: format!("/append-request/{index:03}"),
                        value: index.to_le_bytes().to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append");
            node.commit_to(entry.index).expect("commit");
        }
        node.save_snapshot().expect("save snapshot");
        let snapshot_index = node.snapshot_index();
        let earliest_retained = node.log().first().map(|entry| entry.index).expect("tail");
        let last_log_index = node.last_log_index();
        assert!(snapshot_index > 0);
        assert!(!node.log().is_empty());
        assert!(node.log().len() <= RAFT_COMPACTION_RETAINED_ENTRIES as usize);
        drop(node);

        let heartbeat = store
            .build_append_entries_request_from_next_index(
                &node_id,
                &leader_id,
                last_log_index.saturating_add(1),
            )
            .expect("heartbeat");
        assert!(heartbeat.snapshot.is_none());
        assert!(heartbeat.append.entries.is_empty());
        assert_eq!(&heartbeat.append.leader_id, &leader_id);
        assert_eq!(heartbeat.append.prev_log_index, snapshot_index);

        let near = store
            .build_append_entries_request_from_next_index(
                &node_id,
                &leader_id,
                earliest_retained + 1,
            )
            .expect("near");
        assert!(near.snapshot.is_none());
        assert!(!near.append.entries.is_empty());

        let far = store
            .build_append_entries_request_from_next_index(
                &node_id,
                &leader_id,
                earliest_retained.saturating_sub(1).max(1),
            )
            .expect("far");
        assert!(far.snapshot.is_some());
    }

    #[test]
    fn durable_raft_compaction_retains_log_tail_across_reopen() {
        let root = temp_raft_root("sinomo-kv-retain-tail");
        let node_id = NodeId::from_legacy_named("node_retain_tail").expect("node");
        let paths = KvWalPaths::new(&root);
        let snapshot_index;
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            for index in 1..=400u64 {
                let entry = node
                    .append_local_command(
                        1,
                        KvCommand::Op(KvOp::Put {
                            key: format!("/retain/{index:03}"),
                            value: index.to_le_bytes().to_vec(),
                            lease_id: None,
                        }),
                    )
                    .expect("append");
                node.commit_to(entry.index).expect("commit");
            }
            node.save_snapshot().expect("snapshot");
            snapshot_index = node.snapshot_index();
            assert_eq!(snapshot_index, 400);
            // Compaction keeps a bounded committed tail rather than truncating to empty.
            assert!(!node.log().is_empty());
            assert!(node.log().len() <= 256);
        }

        // The critical property: reopening from disk reloads the tail (the daemon
        // opens a fresh node per replication call), so incremental replication keeps
        // working instead of falling back to a full snapshot every time.
        let node = DurableRaftKvNode::open(node_id, paths).expect("reopen");
        assert!(
            !node.log().is_empty(),
            "retained tail must survive reopen for incremental replication"
        );
        assert!(node.log().len() <= 256);
        assert_eq!(node.snapshot_index(), snapshot_index);
        // State is intact and not double-applied.
        assert_eq!(node.applied_index(), 400);
        assert_eq!(node.store().revision(), KvRevision(400));
        assert_eq!(
            node.store().get("/retain/400").expect("entry").value,
            400u64.to_le_bytes().to_vec()
        );
    }

    #[test]
    fn durable_raft_node_opens_from_tokio_without_blocking_runtime() {
        let root = temp_raft_root("sinomo-kv-async-open");
        let node_id = NodeId::from_legacy_named("node_async_open").expect("node");
        let paths = KvWalPaths::new(&root);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");

        let node = runtime
            .block_on(DurableRaftKvNode::open_async(node_id.clone(), paths))
            .expect("open async");

        assert_eq!(node.node_id(), &node_id);
    }

    #[test]
    fn durable_raft_power_loss_before_commit_does_not_apply_uncommitted_wal() {
        let root = temp_raft_root("sinomo-kv-powerloss-uncommitted");
        let node_id = NodeId::from_legacy_named("node_powerloss_uncommitted").expect("node");
        let paths = KvWalPaths::new(&root);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            node.append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/config/uncommitted".to_string(),
                    value: b"lost".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append uncommitted");
        }

        let mut node = DurableRaftKvNode::open(node_id, paths).expect("reopen after power loss");

        assert!(node.store().get("/config/uncommitted").is_none());
        assert_eq!(node.hard_state().commit_index, 0);
        assert_eq!(node.last_log_index(), 1);
        node.commit_to(1).expect("commit recovered wal entry");
        assert_eq!(
            node.store()
                .get("/config/uncommitted")
                .expect("committed after recovery")
                .value,
            b"lost"
        );
    }

    #[test]
    fn durable_raft_append_local_command_rolls_back_after_wal_failure() {
        let root = temp_raft_root("sinomo-kv-local-append-rollback");
        let node_id = NodeId::from_legacy_named("node_local_append_rollback").expect("node");
        let paths = KvWalPaths::new(&root);
        let mut node = DurableRaftKvNode::open(node_id, paths.clone()).expect("open");
        std::fs::create_dir(&paths.wal).expect("block WAL appends");

        let error = node
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/rollback/local".to_string(),
                    value: b"not-durable".to_vec(),
                    lease_id: None,
                }),
            )
            .expect_err("WAL append should fail");

        assert!(
            error.to_string().contains("wal.sobjlog"),
            "unexpected error: {error}"
        );
        assert_eq!(
            node.last_log_index(),
            0,
            "failed WAL append must not leave an in-memory log entry"
        );
        assert_eq!(node.hard_state(), &RaftHardState::default());
        assert!(node.store().get("/rollback/local").is_none());
    }

    #[test]
    fn durable_raft_append_entries_rolls_back_after_wal_failure() {
        let leader_root = temp_raft_root("sinomo-kv-follower-append-rollback-leader");
        let follower_root = temp_raft_root("sinomo-kv-follower-append-rollback");
        let leader_id = NodeId::from_legacy_named("node_append_rollback_leader").expect("leader");
        let follower_id =
            NodeId::from_legacy_named("node_append_rollback_follower").expect("follower");
        let leader_paths = KvWalPaths::new(&leader_root);
        let follower_paths = KvWalPaths::new(&follower_root);
        let entry = {
            let mut leader =
                DurableRaftKvNode::open(leader_id.clone(), leader_paths).expect("open leader");
            let entry = leader
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/rollback/follower".to_string(),
                        value: b"not-durable".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append leader");
            leader.commit_to(entry.index).expect("commit leader");
            entry
        };
        let mut follower =
            DurableRaftKvNode::open(follower_id, follower_paths.clone()).expect("open follower");
        std::fs::create_dir(&follower_paths.wal).expect("block follower WAL appends");

        let error = follower
            .append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 1,
                leader_id,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![entry],
                leader_commit: 1,
            })
            .expect_err("WAL append should fail");

        assert!(
            error.to_string().contains("wal.sobjlog"),
            "unexpected error: {error}"
        );
        assert_eq!(
            follower.last_log_index(),
            0,
            "failed follower append must not leave an in-memory log entry"
        );
        assert_eq!(follower.hard_state(), &RaftHardState::default());
        assert!(follower.store().get("/rollback/follower").is_none());
    }

    #[test]
    fn durable_raft_append_entries_rolls_back_after_hard_state_failure() {
        let leader_root = temp_raft_root("sinomo-kv-follower-hard-state-rollback-leader");
        let follower_root = temp_raft_root("sinomo-kv-follower-hard-state-rollback");
        let leader_id =
            NodeId::from_legacy_named("node_append_hard_state_rollback_leader").expect("leader");
        let follower_id = NodeId::from_legacy_named("node_append_hard_state_rollback_follower")
            .expect("follower");
        let leader_paths = KvWalPaths::new(&leader_root);
        let follower_paths = KvWalPaths::new(&follower_root);
        let entry = {
            let mut leader =
                DurableRaftKvNode::open(leader_id.clone(), leader_paths).expect("open leader");
            let entry = leader
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/rollback/follower-hard-state".to_string(),
                        value: b"not-committed".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append leader");
            leader.commit_to(entry.index).expect("commit leader");
            entry
        };
        let mut follower =
            DurableRaftKvNode::open(follower_id, follower_paths.clone()).expect("open follower");
        std::fs::remove_file(&follower_paths.hard_state).ok();
        std::fs::create_dir(&follower_paths.hard_state).expect("block hard-state writes");

        let error = follower
            .append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 1,
                leader_id,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![entry],
                leader_commit: 1,
            })
            .expect_err("hard-state persist should fail");

        assert!(
            error.to_string().contains("hard-state.sobj"),
            "unexpected error: {error}"
        );
        assert_eq!(
            follower.hard_state().commit_index,
            0,
            "failed hard-state persistence must roll back in-memory commit index"
        );
        assert_eq!(follower.last_log_index(), 0);
        assert_eq!(follower.applied_index(), 0);
        assert!(
            follower
                .store()
                .get("/rollback/follower-hard-state")
                .is_none(),
            "failed hard-state persistence must not expose the committed value"
        );
    }

    #[test]
    fn durable_raft_commit_rolls_back_after_hard_state_failure() {
        let root = temp_raft_root("sinomo-kv-commit-rollback");
        let node_id = NodeId::from_legacy_named("node_commit_rollback").expect("node");
        let paths = KvWalPaths::new(&root);
        let mut node = DurableRaftKvNode::open(node_id, paths.clone()).expect("open");
        let entry = node
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/rollback/commit".to_string(),
                    value: b"not-committed".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append");
        std::fs::remove_file(&paths.hard_state).expect("remove hard state file");
        std::fs::create_dir(&paths.hard_state).expect("block hard-state writes");

        let error = node
            .commit_to(entry.index)
            .expect_err("hard-state persist should fail");

        assert!(
            error.to_string().contains("hard-state.sobj"),
            "unexpected error: {error}"
        );
        assert_eq!(
            node.hard_state().commit_index,
            0,
            "failed commit persistence must roll back in-memory hard state"
        );
        assert_eq!(node.applied_index(), 0);
        assert!(
            node.store().get("/rollback/commit").is_none(),
            "failed commit persistence must not expose the applied value"
        );
        assert_eq!(
            node.last_log_index(),
            entry.index,
            "the durable uncommitted WAL entry should remain available in memory"
        );
    }

    #[test]
    fn durable_raft_commit_apply_failure_poisons_session_until_reopen() {
        let root = temp_raft_root("sinomo-kv-commit-apply-poison");
        let node_id = NodeId::from_legacy_named("node_commit_apply_poison").expect("node");
        let paths = KvWalPaths::new(&root);
        let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open node");
        for (key, value) in [
            ("/poison/commit/one", b"one".as_slice()),
            ("/poison/commit/two", b"two".as_slice()),
        ] {
            node.append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: key.to_string(),
                    value: value.to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append command");
        }
        fail_cluster_kv_raft_apply_after_entries_for_test(&paths, 1);

        let error = node
            .commit_to(2)
            .expect_err("injected apply failure must escape");
        assert!(matches!(error, KvError::ResourceExhausted { .. }));
        assert!(node.is_poisoned());
        assert_eq!(
            node.commit_to(2).expect_err("poisoned session must fail"),
            KvError::RaftSessionPoisoned
        );
        drop(node);

        let reopened = DurableRaftKvNode::open(node_id, paths).expect("reopen poisoned node");
        assert_eq!(reopened.hard_state().commit_index, 2);
        assert_eq!(reopened.applied_index(), 2);
        assert_eq!(
            reopened
                .store()
                .get("/poison/commit/one")
                .expect("first replayed value")
                .value,
            b"one"
        );
        assert_eq!(
            reopened
                .store()
                .get("/poison/commit/two")
                .expect("second replayed value")
                .value,
            b"two"
        );
    }

    #[test]
    fn durable_raft_append_apply_failure_poisons_session_until_reopen() {
        let leader_root = temp_raft_root("sinomo-kv-append-apply-poison-leader");
        let follower_root = temp_raft_root("sinomo-kv-append-apply-poison-follower");
        let leader_id =
            NodeId::from_legacy_named("node_append_apply_poison_leader").expect("leader");
        let follower_id =
            NodeId::from_legacy_named("node_append_apply_poison_follower").expect("follower");
        let follower_paths = KvWalPaths::new(&follower_root);
        let entries = {
            let mut leader =
                DurableRaftKvNode::open(leader_id.clone(), KvWalPaths::new(&leader_root))
                    .expect("open leader");
            for (key, value) in [
                ("/poison/append/one", b"one".as_slice()),
                ("/poison/append/two", b"two".as_slice()),
            ] {
                leader
                    .append_local_command(
                        1,
                        KvCommand::Op(KvOp::Put {
                            key: key.to_string(),
                            value: value.to_vec(),
                            lease_id: None,
                        }),
                    )
                    .expect("append leader command");
            }
            leader.log().to_vec()
        };
        let mut follower = DurableRaftKvNode::open(follower_id.clone(), follower_paths.clone())
            .expect("open follower");
        fail_cluster_kv_raft_apply_after_entries_for_test(&follower_paths, 1);

        let error = follower
            .append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 1,
                leader_id,
                prev_log_index: 0,
                prev_log_term: 0,
                entries,
                leader_commit: 2,
            })
            .expect_err("injected follower apply failure must escape");
        assert!(matches!(error, KvError::ResourceExhausted { .. }));
        assert!(follower.is_poisoned());
        assert_eq!(
            follower
                .request_vote(RaftRequestVoteRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    candidate_id: follower_id.clone(),
                    last_log_index: 2,
                    last_log_term: 1,
                })
                .expect_err("poisoned session must reject raft operations"),
            KvError::RaftSessionPoisoned
        );
        drop(follower);

        let reopened =
            DurableRaftKvNode::open(follower_id, follower_paths).expect("reopen follower");
        assert_eq!(reopened.hard_state().commit_index, 2);
        assert_eq!(reopened.applied_index(), 2);
        assert_eq!(
            reopened
                .store()
                .get("/poison/append/one")
                .expect("first replayed value")
                .value,
            b"one"
        );
        assert_eq!(
            reopened
                .store()
                .get("/poison/append/two")
                .expect("second replayed value")
                .value,
            b"two"
        );
    }

    #[test]
    fn durable_raft_rejects_commit_beyond_local_log() {
        let root = temp_raft_root("sinomo-kv-commit-beyond-log");
        let node_id = NodeId::from_legacy_named("node_commit_beyond_log").expect("node");
        let paths = KvWalPaths::new(&root);

        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            let error = node.commit_to(1).expect_err("missing log entry");
            assert_eq!(error, KvError::MissingCommittedEntry { index: 1 });
            assert_eq!(
                node.hard_state().commit_index,
                0,
                "rejected commits must not advance in-memory hard state"
            );
        }

        let reopened = DurableRaftKvNode::open(node_id, paths.clone()).expect("reopen");
        assert_eq!(
            reopened.hard_state().commit_index,
            0,
            "rejected commits must not persist impossible hard state"
        );
    }

    #[test]
    fn durable_raft_open_refuses_commit_index_beyond_local_log() {
        let root = temp_raft_root("sinomo-kv-repair-commit-beyond-log");
        let node_id = NodeId::from_legacy_named("node_repair_commit_beyond_log").expect("node");
        let paths = KvWalPaths::new(&root);
        write_object_file(
            &paths.hard_state,
            &RaftHardState {
                commit_index: 7,
                ..RaftHardState::default()
            },
        )
        .expect("write impossible hard state");

        assert_eq!(
            DurableRaftKvNode::open(node_id, paths.clone()).expect_err("missing committed log"),
            KvError::MissingCommittedEntry { index: 1 }
        );
        assert_eq!(
            paths.read_persisted_hard_state().unwrap().commit_index,
            7,
            "recovery must not erase durable knowledge of a committed prefix"
        );
    }

    #[test]
    fn persisted_hard_state_reads_use_identity_cache() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        let root = temp_raft_root("sinomo-kv-hard-state-cache");
        let paths = KvWalPaths::new(&root);
        hard_state_cache().lock().expect("hard-state cache").clear();
        reset_persisted_hard_state_actual_reads_for_test(&paths.hard_state);

        assert_eq!(
            paths.read_persisted_hard_state().expect("read absent"),
            RaftHardState::default()
        );
        assert_eq!(
            persisted_hard_state_actual_reads_for_test(&paths.hard_state),
            1,
            "the first absent-file read should touch the filesystem"
        );
        assert_eq!(
            paths
                .read_persisted_hard_state()
                .expect("read absent again"),
            RaftHardState::default()
        );
        assert_eq!(
            persisted_hard_state_actual_reads_for_test(&paths.hard_state),
            1,
            "unchanged absent hard state should be served from cache"
        );

        let first_leader = NodeId::from_legacy_named("hard_state_cache_first").expect("leader");
        let first = RaftHardState {
            vault_writer_required: false,
            current_term: 3,
            voted_for: Some(first_leader.clone()),
            leader_id: Some(first_leader),
            commit_index: 5,
        };
        paths
            .write_persisted_hard_state(&first)
            .expect("write hard state");
        reset_persisted_hard_state_actual_reads_for_test(&paths.hard_state);
        assert_eq!(
            paths
                .read_persisted_hard_state()
                .expect("read write-through cache"),
            first
        );
        assert_eq!(
            persisted_hard_state_actual_reads_for_test(&paths.hard_state),
            0,
            "local hard-state writes should refresh the read cache"
        );

        let second_leader = NodeId::from_legacy_named("hard_state_cache_second").expect("leader");
        let second = RaftHardState {
            vault_writer_required: false,
            current_term: 4,
            voted_for: Some(second_leader.clone()),
            leader_id: Some(second_leader),
            commit_index: 6,
        };
        write_object_file(&paths.hard_state, &second).expect("external hard-state replace");
        reset_persisted_hard_state_actual_reads_for_test(&paths.hard_state);
        assert_eq!(
            paths
                .read_persisted_hard_state()
                .expect("read external replacement"),
            second
        );
        assert_eq!(
            persisted_hard_state_actual_reads_for_test(&paths.hard_state),
            1,
            "a changed file identity must force one real read"
        );
        assert_eq!(
            paths
                .read_persisted_hard_state()
                .expect("read cached replacement"),
            second
        );
        assert_eq!(
            persisted_hard_state_actual_reads_for_test(&paths.hard_state),
            1,
            "unchanged replacement should be cached after the first read"
        );
    }

    #[test]
    fn replicated_node_commit_gap_does_not_partially_apply() {
        let mut node = ReplicatedKvNode {
            store: InProcessKvStore::new(),
            log: vec![
                KvLogEntry {
                    index: 1,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Put {
                        key: "/gap/one".to_string(),
                        value: b"one".to_vec(),
                        lease_id: None,
                    }),
                    revision: KvRevision::ZERO,
                },
                KvLogEntry {
                    index: 3,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Put {
                        key: "/gap/three".to_string(),
                        value: b"three".to_vec(),
                        lease_id: None,
                    }),
                    revision: KvRevision::ZERO,
                },
            ],
            hard_state: RaftHardState::default(),
            applied_index: 0,
            snapshot_index: 0,
            snapshot_term: 0,
            txn_responses: KvTxnResponseIndex::default(),
        };

        let error = node.commit_to(3).expect_err("missing middle entry");

        assert_eq!(error, KvError::MissingCommittedEntry { index: 2 });
        assert_eq!(node.applied_index, 0);
        assert_eq!(node.hard_state.commit_index, 0);
        assert_eq!(node.store.revision(), KvRevision::ZERO);
        assert!(node.store.get("/gap/one").is_none());
        assert!(node.store.get("/gap/three").is_none());
    }

    #[test]
    fn replicated_node_single_entry_commit_uses_single_entry_plan() {
        let node = ReplicatedKvNode {
            store: InProcessKvStore::new(),
            log: vec![
                KvLogEntry {
                    index: 1,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Put {
                        key: "/commit-plan/one".to_string(),
                        value: b"one".to_vec(),
                        lease_id: None,
                    }),
                    revision: KvRevision::ZERO,
                },
                KvLogEntry {
                    index: 2,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Put {
                        key: "/commit-plan/two".to_string(),
                        value: b"two".to_vec(),
                        lease_id: None,
                    }),
                    revision: KvRevision::ZERO,
                },
            ],
            hard_state: RaftHardState::default(),
            applied_index: 0,
            snapshot_index: 0,
            snapshot_term: 0,
            txn_responses: KvTxnResponseIndex::default(),
        };

        assert!(
            matches!(
                node.entries_to_commit(1).expect("single commit plan"),
                CommitEntries::Single(_)
            ),
            "the common next-entry commit should avoid allocating a one-entry batch"
        );
        assert!(
            matches!(
                node.entries_to_commit(2).expect("batch commit plan"),
                CommitEntries::Batch(entries) if entries.len() == 2
            ),
            "catch-up commits still need the contiguous batch path"
        );
    }

    #[test]
    fn replicated_node_rejects_same_term_conflicting_log_entry() {
        let mut node = ReplicatedKvNode {
            store: InProcessKvStore::new(),
            log: vec![KvLogEntry {
                index: 1,
                term: 1,
                request_id: KvRequestId::generate(),
                command: KvCommand::Op(KvOp::Put {
                    key: "/conflict/original".to_string(),
                    value: b"original".to_vec(),
                    lease_id: None,
                }),
                revision: KvRevision::ZERO,
            }],
            hard_state: RaftHardState::default(),
            applied_index: 0,
            snapshot_index: 0,
            snapshot_term: 0,
            txn_responses: KvTxnResponseIndex::default(),
        };

        let error = node
            .append_entries(vec![KvLogEntry {
                index: 1,
                term: 1,
                request_id: KvRequestId::generate(),
                command: KvCommand::Op(KvOp::Put {
                    key: "/conflict/replacement".to_string(),
                    value: b"replacement".to_vec(),
                    lease_id: None,
                }),
                revision: KvRevision::ZERO,
            }])
            .expect_err("same-term command conflict");

        assert_eq!(error, KvError::ConflictingLogEntry { index: 1 });
        assert_eq!(node.log.len(), 1);
        assert_eq!(
            node.log[0].command,
            KvCommand::Op(KvOp::Put {
                key: "/conflict/original".to_string(),
                value: b"original".to_vec(),
                lease_id: None,
            })
        );
    }

    #[test]
    fn replicated_node_rejects_competing_leader_in_same_term() {
        let leader_a = NodeId::from_legacy_named("node_same_term_leader_a").expect("leader a");
        let leader_b = NodeId::from_legacy_named("node_same_term_leader_b").expect("leader b");
        let mut node = ReplicatedKvNode {
            store: InProcessKvStore::new(),
            log: Vec::new(),
            hard_state: RaftHardState::default(),
            applied_index: 0,
            snapshot_index: 0,
            snapshot_term: 0,
            txn_responses: KvTxnResponseIndex::default(),
        };

        let accepted = node
            .handle_append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 7,
                leader_id: leader_a.clone(),
                prev_log_index: 0,
                prev_log_term: 0,
                entries: Vec::new(),
                leader_commit: 0,
            })
            .expect("first leader heartbeat");
        assert!(accepted.response.success);

        let rejected = node
            .handle_append_entries(RaftAppendEntriesRequest {
                writer_protocol: Default::default(),
                term: 7,
                leader_id: leader_b,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![KvLogEntry {
                    index: 1,
                    term: 7,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Barrier,
                    revision: KvRevision::ZERO,
                }],
                leader_commit: 1,
            })
            .expect("competing heartbeat is a protocol rejection");

        assert!(!rejected.response.success);
        assert_eq!(rejected.response.term, 7);
        assert_eq!(node.hard_state.leader_id.as_ref(), Some(&leader_a));
        assert_eq!(node.last_log_index(), 0);
        assert_eq!(node.applied_index, 0);
    }

    #[test]
    fn durable_raft_local_truncation_refuses_pending_history() {
        let root = temp_raft_root("sinomo-kv-discard-uncommitted-tail");
        let node_id = NodeId::from_legacy_named("node_discard_uncommitted_tail").expect("node");
        let paths = KvWalPaths::new(&root);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            let committed = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/committed".to_string(),
                        value: b"kept".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append committed");
            node.commit_to(committed.index).expect("commit first");
            let uncommitted = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/uncommitted".to_string(),
                        value: b"dropped".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append uncommitted");
            assert_eq!(uncommitted.index, 2);
            assert_eq!(node.last_log_index(), 2);
        }

        assert!(matches!(
            DurableRaftKvNode::open_discarding_uncommitted_tail(node_id.clone(), paths.clone()),
            Err(KvError::RaftLogTruncationDenied {
                commit_index: 1,
                last_log_index: 2
            })
        ));
        {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("preserving reopen");
            assert_eq!(node.hard_state().commit_index, 1);
            assert_eq!(node.last_log_index(), 2);
            assert_eq!(
                node.store().get("/config/committed").unwrap().value,
                b"kept"
            );
            assert!(node.store().get("/config/uncommitted").is_none());
            assert!(matches!(
                node.discard_uncommitted_tail(),
                Err(KvError::RaftLogTruncationDenied { .. })
            ));
            let replacement = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/replacement".to_string(),
                        value: b"next".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append replacement");
            assert_eq!(replacement.index, 3);
        }

        let node = DurableRaftKvNode::open(node_id, paths).expect("reopen after discard");
        assert_eq!(node.last_log_index(), 3);
        assert_eq!(node.hard_state().commit_index, 1);
        assert!(node.store().get("/config/replacement").is_none());
    }

    #[test]
    fn durable_raft_observe_higher_term_clears_vote_and_leader() {
        let root = temp_raft_root("sinomo-kv-observe-higher-term");
        let node_id = NodeId::from_legacy_named("node_observe_higher_term").expect("node");
        let leader_id = NodeId::from_legacy_named("node_observe_higher_term_leader").expect("node");
        let paths = KvWalPaths::new(&root);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            node.request_vote(RaftRequestVoteRequest {
                writer_protocol: Default::default(),
                term: 2,
                candidate_id: leader_id.clone(),
                last_log_index: 0,
                last_log_term: 0,
            })
            .expect("vote");
            let append = node
                .append_entries(RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    leader_id,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: Vec::new(),
                    leader_commit: 0,
                })
                .expect("append");
            assert!(append.success);
            assert!(node.hard_state().voted_for.is_some());
            assert!(node.hard_state().leader_id.is_some());
            assert!(node.observe_term(5).expect("observe higher term"));
            assert_eq!(node.hard_state().current_term, 5);
            assert!(node.hard_state().voted_for.is_none());
            assert!(node.hard_state().leader_id.is_none());
            assert!(!node.observe_term(4).expect("ignore lower term"));
        }

        let node = DurableRaftKvNode::open(node_id, paths).expect("reopen");
        assert_eq!(node.hard_state().current_term, 5);
        assert!(node.hard_state().voted_for.is_none());
        assert!(node.hard_state().leader_id.is_none());
    }

    #[test]
    fn durable_raft_power_loss_after_commit_replays_committed_state() {
        let root = temp_raft_root("sinomo-kv-powerloss-committed");
        let node_id = NodeId::from_legacy_named("node_powerloss_committed").expect("node");
        let paths = KvWalPaths::new(&root);
        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            let entry = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/committed".to_string(),
                        value: b"survives".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append committed");
            node.commit_to(entry.index).expect("persist commit");
        }

        let node = DurableRaftKvNode::open(node_id, paths).expect("reopen after power loss");

        assert_eq!(node.hard_state().commit_index, 1);
        assert_eq!(
            node.store()
                .get("/config/committed")
                .expect("committed value")
                .value,
            b"survives"
        );
    }

    #[test]
    fn durable_raft_persists_higher_term_from_rejected_append() {
        let root = temp_raft_root("sinomo-kv-rejected-append-term");
        let follower_id = NodeId::from_legacy_named("node_rejected_append_follower").expect("node");
        let leader_id = NodeId::from_legacy_named("node_rejected_append_leader").expect("node");
        let paths = KvWalPaths::new(&root);
        {
            let mut follower =
                DurableRaftKvNode::open(follower_id.clone(), paths.clone()).expect("open follower");
            let entry = follower
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/local".to_string(),
                        value: b"local".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append local");
            follower.commit_to(entry.index).expect("commit local");

            let response = follower
                .append_entries(RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    leader_id: leader_id.clone(),
                    prev_log_index: 99,
                    prev_log_term: 2,
                    entries: Vec::new(),
                    leader_commit: 0,
                })
                .expect("rejected append response");

            assert!(!response.success);
            assert_eq!(follower.hard_state().current_term, 2);
            assert_eq!(follower.hard_state().leader_id.as_ref(), Some(&leader_id));
        }

        let reopened =
            DurableRaftKvNode::open(follower_id, paths.clone()).expect("reopen follower");
        assert_eq!(reopened.hard_state().current_term, 2);
        assert_eq!(reopened.hard_state().leader_id.as_ref(), Some(&leader_id));
        assert_eq!(
            reopened
                .store()
                .get("/config/local")
                .expect("committed local value")
                .value,
            b"local"
        );
    }

    #[test]
    fn durable_raft_unchanged_heartbeat_does_not_rewrite_hard_state() {
        let root = temp_raft_root("sinomo-kv-unchanged-heartbeat");
        let follower_id =
            NodeId::from_legacy_named("node_unchanged_heartbeat_follower").expect("node");
        let leader_id = NodeId::from_legacy_named("node_unchanged_heartbeat_leader").expect("node");
        let paths = KvWalPaths::new(&root);
        let heartbeat = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: 2,
            leader_id,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: Vec::new(),
            leader_commit: 0,
        };

        {
            let mut follower =
                DurableRaftKvNode::open(follower_id.clone(), paths.clone()).expect("open");
            let response = follower
                .append_entries(heartbeat.clone())
                .expect("initial heartbeat");
            assert!(response.success);
        }
        let before = fs::metadata(&paths.hard_state)
            .expect("hard state metadata")
            .modified()
            .expect("hard state modified");
        thread::sleep(Duration::from_millis(20));
        {
            let mut follower = DurableRaftKvNode::open(follower_id, paths.clone()).expect("reopen");
            let response = follower
                .append_entries(heartbeat)
                .expect("unchanged heartbeat");
            assert!(response.success);
        }
        let after = fs::metadata(&paths.hard_state)
            .expect("hard state metadata after")
            .modified()
            .expect("hard state modified after");

        assert_eq!(before, after);
    }

    #[test]
    fn durable_raft_unchanged_heartbeat_with_wal_tail_does_not_rewrite_files() {
        let root = temp_raft_root("sinomo-kv-unchanged-heartbeat-wal");
        let follower_id =
            NodeId::from_legacy_named("node_unchanged_heartbeat_wal_follower").expect("node");
        let leader_id =
            NodeId::from_legacy_named("node_unchanged_heartbeat_wal_leader").expect("node");
        let paths = KvWalPaths::new(&root);
        let entry = KvLogEntry {
            index: 1,
            term: 2,
            request_id: KvRequestId::generate(),
            command: KvCommand::Op(KvOp::Put {
                key: "/config/heartbeat-wal".to_string(),
                value: b"reachable".to_vec(),
                lease_id: None,
            }),
            revision: KvRevision::ZERO,
        };

        {
            let mut follower =
                DurableRaftKvNode::open(follower_id.clone(), paths.clone()).expect("open");
            let response = follower
                .append_entries(RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    leader_id: leader_id.clone(),
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![entry],
                    leader_commit: 0,
                })
                .expect("append leader entry");
            assert!(response.success);
            let response = follower
                .append_entries(RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    leader_id: leader_id.clone(),
                    prev_log_index: 1,
                    prev_log_term: 2,
                    entries: Vec::new(),
                    leader_commit: 1,
                })
                .expect("commit leader entry");
            assert!(response.success);
        }

        let hard_state_before = fs::metadata(&paths.hard_state)
            .expect("hard state metadata")
            .modified()
            .expect("hard state modified");
        let wal_before = fs::metadata(&paths.wal)
            .expect("wal metadata")
            .modified()
            .expect("wal modified");
        thread::sleep(Duration::from_millis(20));

        {
            let mut follower = DurableRaftKvNode::open(follower_id, paths.clone()).expect("reopen");
            let response = follower
                .append_entries(RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 2,
                    leader_id,
                    prev_log_index: 1,
                    prev_log_term: 2,
                    entries: Vec::new(),
                    leader_commit: 1,
                })
                .expect("unchanged heartbeat");
            assert!(response.success);
        }

        let hard_state_after = fs::metadata(&paths.hard_state)
            .expect("hard state metadata after")
            .modified()
            .expect("hard state modified after");
        let wal_after = fs::metadata(&paths.wal)
            .expect("wal metadata after")
            .modified()
            .expect("wal modified after");

        assert_eq!(hard_state_before, hard_state_after);
        assert_eq!(wal_before, wal_after);
    }

    #[test]
    fn durable_raft_noop_requests_do_not_create_hard_state_file() {
        let root = temp_raft_root("sinomo-kv-noop-hard-state");
        let node_id = NodeId::from_legacy_named("node_noop_hard_state").expect("node");
        let candidate_id = NodeId::from_legacy_named("node_noop_candidate").expect("candidate");
        let leader_id = NodeId::from_legacy_named("node_noop_leader").expect("leader");
        let paths = KvWalPaths::new(&root);

        {
            let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open");
            let vote = node
                .request_vote(RaftRequestVoteRequest {
                    writer_protocol: Default::default(),
                    term: 0,
                    candidate_id,
                    last_log_index: 0,
                    last_log_term: 0,
                })
                .expect("stale vote");
            assert!(!vote.vote_granted);
            let append = node
                .append_entries(RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 0,
                    leader_id,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: Vec::new(),
                    leader_commit: 0,
                })
                .expect("stale append");
            assert!(!append.success);
        }
        assert!(
            !paths.hard_state.exists(),
            "rejected requests that do not change hard state should not create a hard-state file"
        );

        {
            let mut node = DurableRaftKvNode::open(node_id, paths.clone()).expect("reopen");
            assert!(node.observe_term(2).expect("observe higher term"));
        }
        assert!(
            paths.hard_state.exists(),
            "real hard-state changes must still be persisted"
        );
    }

    #[test]
    fn durable_raft_duplicate_append_entries_do_not_grow_wal() {
        let leader_root = temp_raft_root("sinomo-kv-duplicate-append-leader");
        let follower_root = temp_raft_root("sinomo-kv-duplicate-append-follower");
        let leader_id = NodeId::from_legacy_named("node_duplicate_append_leader").expect("leader");
        let follower_id =
            NodeId::from_legacy_named("node_duplicate_append_follower").expect("follower");
        let leader_paths = KvWalPaths::new(&leader_root);
        let follower_paths = KvWalPaths::new(&follower_root);
        let entry = {
            let mut leader =
                DurableRaftKvNode::open(leader_id.clone(), leader_paths).expect("open leader");
            let entry = leader
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/duplicate".to_string(),
                        value: b"value".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append leader entry");
            leader.commit_to(entry.index).expect("commit leader entry");
            entry
        };
        let request = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: 1,
            leader_id,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry],
            leader_commit: 1,
        };

        {
            let mut follower = DurableRaftKvNode::open(follower_id.clone(), follower_paths.clone())
                .expect("open follower");
            assert!(
                follower
                    .append_entries(request.clone())
                    .expect("append")
                    .success
            );
        }
        let before_len = fs::metadata(&follower_paths.wal)
            .expect("follower wal metadata")
            .len();
        {
            let mut follower = DurableRaftKvNode::open(follower_id, follower_paths.clone())
                .expect("reopen follower");
            assert!(
                follower
                    .append_entries(request)
                    .expect("duplicate append")
                    .success
            );
        }
        let after_len = fs::metadata(&follower_paths.wal)
            .expect("follower wal metadata after")
            .len();

        assert_eq!(before_len, after_len);
    }

    #[test]
    fn delayed_stale_append_entries_do_not_roll_back_committed_state() {
        let leader_root = temp_raft_root("sinomo-kv-latency-leader");
        let follower_root = temp_raft_root("sinomo-kv-latency-follower");
        let leader_id = NodeId::from_legacy_named("node_latency_leader").expect("node");
        let follower_id = NodeId::from_legacy_named("node_latency_follower").expect("node");
        let leader_paths = KvWalPaths::new(&leader_root);
        let follower_paths = KvWalPaths::new(&follower_root);
        let mut leader =
            DurableRaftKvNode::open(leader_id.clone(), leader_paths).expect("leader open");
        let mut follower =
            DurableRaftKvNode::open(follower_id.clone(), follower_paths).expect("follower open");

        let first = leader
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/config/a".to_string(),
                    value: b"one".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append first");
        leader.commit_to(first.index).expect("commit first");
        let stale_append = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: 1,
            leader_id: leader_id.clone(),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: leader.log().to_vec(),
            leader_commit: 1,
        };
        let second = leader
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/config/b".to_string(),
                    value: b"two".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append second");
        leader.commit_to(second.index).expect("commit second");
        let current_append = RaftAppendEntriesRequest {
            writer_protocol: Default::default(),
            term: 1,
            leader_id,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: leader.log().to_vec(),
            leader_commit: 2,
        };

        assert!(
            follower
                .append_entries(current_append)
                .expect("current append")
                .success
        );
        assert_eq!(
            follower
                .store()
                .get("/config/b")
                .expect("second value")
                .value,
            b"two"
        );
        assert!(
            follower
                .append_entries(stale_append)
                .expect("stale append")
                .success
        );

        assert_eq!(follower.hard_state().commit_index, 2);
        assert_eq!(
            follower
                .store()
                .get("/config/a")
                .expect("first value")
                .value,
            b"one"
        );
        assert_eq!(
            follower
                .store()
                .get("/config/b")
                .expect("second value")
                .value,
            b"two"
        );
    }

    #[test]
    fn optional_snapshot_append_restores_newer_snapshot() {
        let leader_root = temp_raft_root("sinomo-kv-optional-snapshot-append-leader");
        let follower_root = temp_raft_root("sinomo-kv-optional-snapshot-append-follower");
        let leader_id = NodeId::from_legacy_named("node_optional_snapshot_leader").expect("node");
        let follower_id =
            NodeId::from_legacy_named("node_optional_snapshot_follower").expect("node");
        let mut leader = DurableRaftKvNode::open(leader_id.clone(), KvWalPaths::new(&leader_root))
            .expect("leader open");
        let mut follower = DurableRaftKvNode::open(follower_id, KvWalPaths::new(&follower_root))
            .expect("follower open");

        let entry = leader
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/config/snapshot".to_string(),
                    value: b"from-snapshot".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append leader command");
        leader
            .commit_to(entry.index)
            .expect("commit leader command");
        let snapshot = leader.save_snapshot().expect("save leader snapshot");

        let outcome = follower
            .apply_append_entries_with_optional_snapshot(
                Some(snapshot.clone()),
                RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 1,
                    leader_id,
                    prev_log_index: snapshot.last_included_index,
                    prev_log_term: snapshot.last_included_term,
                    entries: Vec::new(),
                    leader_commit: snapshot.last_included_index,
                },
            )
            .expect("apply append with snapshot");

        assert!(outcome.response.success);
        assert!(outcome.snapshot_restored);
        assert!(outcome.committed_events.is_empty());
        assert_eq!(
            follower.hard_state().commit_index,
            snapshot.last_included_index
        );
        assert_eq!(
            follower
                .store()
                .get("/config/snapshot")
                .expect("restored value")
                .value,
            b"from-snapshot"
        );
    }

    #[test]
    fn optional_snapshot_append_refuses_same_index_committed_overwrite() {
        let leader_root = temp_raft_root("sinomo-kv-same-index-refusal-leader");
        let follower_root = temp_raft_root("sinomo-kv-same-index-refusal-follower");
        let leader_id =
            NodeId::from_legacy_named("node_same_index_refusal_leader").expect("leader node");
        let follower_id =
            NodeId::from_legacy_named("node_same_index_refusal_follower").expect("follower node");
        let follower_paths = KvWalPaths::new(&follower_root);

        let leader_snapshot = {
            let mut leader =
                DurableRaftKvNode::open(leader_id.clone(), KvWalPaths::new(&leader_root))
                    .expect("leader open");
            let entry = leader
                .append_local_command(
                    2,
                    KvCommand::Op(KvOp::Delete {
                        key: "/config/divergent".to_string(),
                    }),
                )
                .expect("append leader no-effect command");
            leader
                .commit_to(entry.index)
                .expect("commit leader command");
            leader.save_snapshot().expect("save leader snapshot")
        };

        {
            let mut follower = DurableRaftKvNode::open(follower_id.clone(), follower_paths.clone())
                .expect("follower open");
            let divergent_entry = follower
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/config/divergent".to_string(),
                        value: b"stale-local-value".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append divergent follower command");
            follower
                .commit_to(divergent_entry.index)
                .expect("commit divergent follower command");

            assert_eq!(
                leader_snapshot.last_included_index,
                follower.applied_index()
            );
            assert_eq!(leader_snapshot.last_included_term, 2);
            assert_eq!(follower.term_at(follower.applied_index()), Some(1));
            assert!(
                leader_snapshot.kv.revision < follower.store().revision(),
                "fixture requires distinct committed materialized states at one index"
            );

            let authority_heartbeat = follower
                .append_entries(RaftAppendEntriesRequest {
                    writer_protocol: Default::default(),
                    term: 3,
                    leader_id: leader_id.clone(),
                    prev_log_index: follower.applied_index(),
                    prev_log_term: 1,
                    entries: Vec::new(),
                    leader_commit: follower.hard_state().commit_index,
                })
                .expect("establish current leader");
            assert!(authority_heartbeat.success);
            assert_eq!(follower.hard_state().current_term, 3);
            assert_eq!(follower.hard_state().leader_id.as_ref(), Some(&leader_id));

            let outcome = follower
                .apply_append_entries_with_optional_snapshot(
                    Some(leader_snapshot.clone()),
                    RaftAppendEntriesRequest {
                        writer_protocol: Default::default(),
                        term: 3,
                        leader_id: leader_id.clone(),
                        prev_log_index: leader_snapshot.last_included_index,
                        prev_log_term: leader_snapshot.last_included_term,
                        entries: Vec::new(),
                        leader_commit: leader_snapshot.last_included_index,
                    },
                )
                .expect("reject same-index mismatch without overwriting committed state");

            assert!(!outcome.response.success);
            assert!(!outcome.snapshot_restored);
            assert_eq!(follower.term_at(follower.applied_index()), Some(1));
            assert_ne!(follower.store().revision(), leader_snapshot.kv.revision);
            assert_eq!(
                follower
                    .store()
                    .get("/config/divergent")
                    .expect("committed local value remains")
                    .value,
                b"stale-local-value"
            );
        }

        let reopened =
            DurableRaftKvNode::open(follower_id, follower_paths).expect("reopen follower");
        assert_eq!(
            reopened.applied_index(),
            leader_snapshot.last_included_index
        );
        assert_eq!(
            reopened.hard_state().commit_index,
            leader_snapshot.last_included_index
        );
        assert_eq!(reopened.hard_state().current_term, 3);
        assert_eq!(reopened.hard_state().leader_id.as_ref(), Some(&leader_id));
        assert_eq!(reopened.term_at(reopened.applied_index()), Some(1));
        assert_ne!(reopened.store().revision(), leader_snapshot.kv.revision);
        assert_eq!(
            reopened
                .store()
                .get("/config/divergent")
                .expect("committed local value remains after reopen")
                .value,
            b"stale-local-value"
        );
    }

    #[test]
    fn snapshot_restore_preserves_watchable_event_history() {
        let mut store = InProcessKvStore::new();
        store.put("/watch/a", b"one".to_vec(), None).expect("put");
        let snapshot = store.snapshot().expect("snapshot");
        let mut restored = InProcessKvStore::restore(snapshot).expect("restore");

        let watch_id = restored
            .watch_prefix("/watch/", KvRevision(1))
            .expect("watch after restore");
        let events = restored.drain_watch(watch_id).expect("events");

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].key, "/watch/a");
    }

    #[test]
    fn durable_raft_node_recovers_by_truncating_corrupt_wal_tail() {
        let root = temp_raft_root("sinomo-kv-corrupt-wal");
        let node_id = NodeId::from_legacy_named("node_corrupt_wal").expect("node id");
        let paths = KvWalPaths::new(&root);
        let mut node = DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open node");
        let before_snapshot = node
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/before-snapshot".to_string(),
                    value: b"one".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append before snapshot");
        node.commit_to(before_snapshot.index)
            .expect("commit before snapshot");
        node.save_snapshot().expect("snapshot");
        let after_snapshot = node
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/after-snapshot".to_string(),
                    value: b"two".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append after snapshot");
        node.commit_to(after_snapshot.index)
            .expect("commit after snapshot");
        drop(node);

        let mut wal = OpenOptions::new()
            .append(true)
            .open(&paths.wal)
            .expect("open wal");
        writeln!(wal, "{{\"index\":{{broken").expect("corrupt wal");
        writeln!(wal, "still broken").expect("corrupt wal continuation");
        drop(wal);

        let recovered = DurableRaftKvNode::open(node_id, paths.clone()).expect("recover node");
        assert_eq!(
            recovered
                .store()
                .get("/after-snapshot")
                .expect("valid entry after snapshot")
                .value,
            b"two"
        );
        let rewritten = std::fs::read(&paths.wal).expect("rewritten wal");
        assert!(
            !rewritten
                .windows(b"broken".len())
                .any(|window| window == b"broken")
        );
        assert!(
            fs::read_dir(&paths.root)
                .expect("raft dir")
                .filter_map(Result::ok)
                .filter_map(|entry| entry.file_name().to_str().map(str::to_string))
                .all(|name| !name.starts_with(".wal.sobjlog.tmp-")),
            "WAL repair must not leave rewrite temp files behind"
        );
    }

    #[test]
    fn durable_raft_open_repairs_wal_records_already_covered_by_snapshot() {
        let root = temp_raft_root("sinomo-kv-snapshot-covered-wal");
        let node_id = NodeId::from_legacy_named("node_snapshot_covered_wal").expect("node id");
        let paths = KvWalPaths::new(&root);
        let command_count = RAFT_COMPACTION_RETAINED_ENTRIES + 20;
        let overgrown_log = {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open node");
            for index in 1..=command_count {
                let entry = node
                    .append_local_command(
                        1,
                        KvCommand::Op(KvOp::Put {
                            key: format!("/covered/{index}"),
                            value: index.to_be_bytes().to_vec(),
                            lease_id: None,
                        }),
                    )
                    .expect("append command");
                node.commit_to(entry.index).expect("commit command");
            }
            let overgrown_log = node.log().to_vec();
            assert!(
                overgrown_log.len() > RAFT_COMPACTION_RETAINED_ENTRIES as usize,
                "fixture should start with a WAL larger than the retained tail"
            );
            node.save_snapshot().expect("snapshot");
            rewrite_wal_entries(&paths.wal, &overgrown_log).expect("restore overgrown wal");
            overgrown_log
        };

        let before = read_wal_entries(&paths.wal, None, 0).expect("read overgrown wal");
        assert_eq!(before.entries.len(), overgrown_log.len());
        assert!(!before.truncated);

        let recovered = DurableRaftKvNode::open(node_id, paths.clone()).expect("recover node");
        assert_eq!(
            recovered
                .store()
                .get(&format!("/covered/{command_count}"))
                .expect("last committed value")
                .value,
            command_count.to_be_bytes().to_vec()
        );
        drop(recovered);

        let after = read_wal_entries(&paths.wal, None, 0).expect("read repaired wal");
        assert!(!after.truncated);
        assert!(
            after.entries.len() <= RAFT_COMPACTION_RETAINED_ENTRIES as usize,
            "recovery should rewrite snapshot-covered WAL records out of the file"
        );
        assert_eq!(
            after.entries.last().map(|entry| entry.index),
            Some(command_count)
        );
        assert!(
            after
                .entries
                .first()
                .is_some_and(|entry| entry.index > overgrown_log[0].index),
            "repaired WAL should start after the redundant pre-retention records"
        );
    }

    #[test]
    fn durable_raft_open_repairs_gapped_valid_wal_tail() {
        let root = temp_raft_root("sinomo-kv-gapped-valid-wal");
        let node_id = NodeId::from_legacy_named("node_gapped_valid_wal").expect("node id");
        let paths = KvWalPaths::new(&root);
        {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open node");
            let first = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/gap/one".to_string(),
                        value: b"one".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append first");
            node.commit_to(first.index).expect("commit first");
        }
        {
            let mut wal = OpenOptions::new()
                .append(true)
                .open(&paths.wal)
                .expect("open wal");
            write_wal_record(
                &mut wal,
                &KvLogEntry {
                    index: 3,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Put {
                        key: "/gap/three".to_string(),
                        value: b"three".to_vec(),
                        lease_id: None,
                    }),
                    revision: KvRevision::ZERO,
                },
                &paths.wal,
            )
            .expect("write gapped valid tail");
            wal.sync_data().expect("sync gapped tail");
        }

        let recovered = DurableRaftKvNode::open(node_id, paths.clone()).expect("recover node");
        assert_eq!(
            recovered.store().get("/gap/one").expect("kept").value,
            b"one"
        );
        assert!(
            recovered.store().get("/gap/three").is_none(),
            "gapped valid WAL tail must not be applied"
        );
        assert_eq!(recovered.hard_state().commit_index, 1);
        drop(recovered);

        let repaired = read_wal_entries(&paths.wal, None, 0).expect("read repaired wal");
        assert_eq!(
            repaired
                .entries
                .iter()
                .map(|entry| entry.index)
                .collect::<Vec<_>>(),
            vec![1],
            "WAL rewrite should keep only the contiguous safe prefix"
        );
        assert!(!repaired.truncated);
    }

    #[test]
    fn durable_raft_open_repairs_same_term_conflicting_wal_tail() {
        let root = temp_raft_root("sinomo-kv-conflicting-valid-wal");
        let node_id = NodeId::from_legacy_named("node_conflicting_valid_wal").expect("node id");
        let paths = KvWalPaths::new(&root);
        {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open node");
            node.append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/conflict/original".to_string(),
                    value: b"original".to_vec(),
                    lease_id: None,
                }),
            )
            .expect("append original");
        }
        {
            let mut wal = OpenOptions::new()
                .append(true)
                .open(&paths.wal)
                .expect("open wal");
            write_wal_record(
                &mut wal,
                &KvLogEntry {
                    index: 1,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Put {
                        key: "/conflict/replacement".to_string(),
                        value: b"replacement".to_vec(),
                        lease_id: None,
                    }),
                    revision: KvRevision::ZERO,
                },
                &paths.wal,
            )
            .expect("write conflicting valid tail");
            wal.sync_data().expect("sync conflicting tail");
        }

        let recovered = DurableRaftKvNode::open(node_id, paths.clone()).expect("recover node");
        assert_eq!(recovered.last_log_index(), 1);
        assert_eq!(
            recovered.log()[0].command,
            KvCommand::Op(KvOp::Put {
                key: "/conflict/original".to_string(),
                value: b"original".to_vec(),
                lease_id: None,
            })
        );
        drop(recovered);

        let repaired = read_wal_entries(&paths.wal, None, 0).expect("read repaired wal");
        assert_eq!(repaired.entries.len(), 1);
        assert_eq!(
            repaired.entries[0].command,
            KvCommand::Op(KvOp::Put {
                key: "/conflict/original".to_string(),
                value: b"original".to_vec(),
                lease_id: None,
            })
        );
        assert!(!repaired.truncated);
    }

    #[test]
    fn wal_rewrite_cleans_temp_file_after_replace_failure() {
        let root = temp_raft_root("sinomo-kv-wal-temp-cleanup");
        let path = root.join("wal.sobjlog");
        std::fs::create_dir_all(&path).expect("target directory");
        let entry = KvLogEntry {
            index: 1,
            term: 1,
            request_id: KvRequestId::generate(),
            command: KvCommand::Op(KvOp::Delete {
                key: "/wal/temp-cleanup".to_string(),
            }),
            revision: KvRevision::ZERO,
        };

        let error = rewrite_wal_entries(&path, &[entry]).expect_err("directory replace fails");
        assert!(
            error.to_string().contains("wal.sobjlog"),
            "unexpected error: {error}"
        );
        assert!(
            fs::read_dir(&root)
                .expect("raft dir")
                .filter_map(Result::ok)
                .filter_map(|entry| entry.file_name().to_str().map(str::to_string))
                .all(|name| !name.starts_with(".wal.sobjlog.tmp-")),
            "failed WAL rewrite must not leave staged temp files behind"
        );
    }

    #[test]
    fn durable_raft_ignores_leftover_wal_rewrite_temp_file() {
        let root = temp_raft_root("sinomo-kv-leftover-wal-temp");
        let node_id = NodeId::from_legacy_named("node_leftover_wal_temp").expect("node id");
        let paths = KvWalPaths::new(&root);
        {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open node");
            let committed = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/committed".to_string(),
                        value: b"kept".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append committed");
            node.commit_to(committed.index).expect("commit");
        }

        let temp_path = paths.root.join(".wal.sobjlog.tmp-leftover");
        {
            let mut temp = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&temp_path)
                .expect("open leftover temp");
            write_wal_record(
                &mut temp,
                &KvLogEntry {
                    index: 2,
                    term: 1,
                    request_id: KvRequestId::generate(),
                    command: KvCommand::Op(KvOp::Put {
                        key: "/temp-only".to_string(),
                        value: b"ignored".to_vec(),
                        lease_id: None,
                    }),
                    revision: KvRevision::ZERO,
                },
                &temp_path,
            )
            .expect("write temp entry");
            temp.sync_all().expect("sync temp");
        }

        let recovered = DurableRaftKvNode::open(node_id, paths.clone()).expect("recover node");
        assert_eq!(
            recovered
                .store()
                .get("/committed")
                .expect("committed value")
                .value,
            b"kept"
        );
        assert!(
            recovered.store().get("/temp-only").is_none(),
            "leftover WAL rewrite temp files must not be replayed"
        );
    }

    #[test]
    fn durable_raft_rejects_oversized_command_before_wal_write() {
        let root = temp_raft_root("sinomo-kv-oversized-command-before-wal");
        let node_id = NodeId::from_legacy_named("node_oversized_command").expect("node id");
        let paths = KvWalPaths::new(&root);
        let mut node = DurableRaftKvNode::open(node_id, paths.clone()).expect("open node");

        let error = node
            .append_local_command(
                1,
                KvCommand::Op(KvOp::Put {
                    key: "/large/value".to_string(),
                    value: vec![0_u8; MAX_KV_VALUE_BYTES + 1],
                    lease_id: None,
                }),
            )
            .expect_err("value limit");

        assert_eq!(
            error,
            KvError::ValueTooLarge {
                actual_bytes: MAX_KV_VALUE_BYTES + 1,
                max_bytes: MAX_KV_VALUE_BYTES,
            }
        );
        assert_eq!(node.last_log_index(), 0);
        assert!(
            !paths.wal.exists(),
            "oversized command should be rejected before WAL creation"
        );
    }

    #[test]
    fn durable_raft_rejects_oversized_wal_record_before_allocation() {
        let root = temp_raft_root("sinomo-kv-oversized-wal-record");
        let node_id = NodeId::from_legacy_named("node_oversized_wal").expect("node id");
        let paths = KvWalPaths::new(&root);
        {
            let mut node =
                DurableRaftKvNode::open(node_id.clone(), paths.clone()).expect("open node");
            let committed = node
                .append_local_command(
                    1,
                    KvCommand::Op(KvOp::Put {
                        key: "/before-oversized".to_string(),
                        value: b"kept".to_vec(),
                        lease_id: None,
                    }),
                )
                .expect("append committed");
            node.commit_to(committed.index).expect("commit");
        }

        let mut wal = OpenOptions::new()
            .append(true)
            .open(&paths.wal)
            .expect("open wal");
        wal.write_all(&((MAX_WAL_RECORD_BYTES as u32 + 1).to_be_bytes()))
            .expect("write oversized length");
        wal.write_all(b"ignored").expect("write tail");
        drop(wal);

        let recovered = DurableRaftKvNode::open(node_id, paths.clone()).expect("recover node");
        assert_eq!(
            recovered
                .store()
                .get("/before-oversized")
                .expect("valid entry before oversized record")
                .value,
            b"kept"
        );
        let rewritten = std::fs::read(&paths.wal).expect("rewritten wal");
        assert!(
            !rewritten
                .windows(b"ignored".len())
                .any(|window| window == b"ignored"),
            "oversized WAL tail should be truncated without allocating its advertised size"
        );
    }

    #[test]
    fn snapshot_cache_validates_full_identity_and_stays_bounded() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        // Inode discrimination: a same-(mtime, len) rewrite lands on a fresh inode
        // (temp + atomic rename), so it must miss rather than serve a stale parse.
        let root = temp_raft_root("kv-snapshot-cache-identity");
        let path = root.join("snap.sobj");
        let snapshot = Arc::new(InProcessKvStore::new().snapshot().expect("snapshot"));
        let mtime = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000));
        let id = FileIdentity {
            mtime,
            len: 4096,
            ino: 11,
        };
        cache_store_snapshot(&path, id, snapshot.clone());

        assert!(
            cache_lookup_snapshot(&path, id).is_some(),
            "exact identity must hit"
        );
        assert!(
            cache_lookup_snapshot(&path, FileIdentity { ino: 12, ..id }).is_none(),
            "same mtime+len but a new inode must miss (closes the mtime-granularity window)"
        );
        assert!(
            cache_lookup_snapshot(&path, FileIdentity { len: 4097, ..id }).is_none(),
            "a different length must miss"
        );
        assert!(
            cache_lookup_snapshot(&path, FileIdentity { mtime: None, ..id }).is_none(),
            "an unverifiable mtime must never hit"
        );
        materialized_snapshot_cache()
            .lock()
            .expect("cache")
            .remove(&path);

        // Capacity bound: inserting past the cap must never grow the map beyond it.
        // (Asserted as an invariant — robust even while other tests touch the cache.)
        for i in 0..(FILE_CACHE_CAPACITY + 64) {
            let path = std::path::PathBuf::from(format!("/sinomo-kv-cap-test/{i}.sobj"));
            cache_store_snapshot(
                &path,
                FileIdentity {
                    mtime,
                    len: 1,
                    ino: i as u64,
                },
                snapshot.clone(),
            );
        }
        let len = materialized_snapshot_cache().lock().expect("cache").len();
        assert!(
            len <= FILE_CACHE_CAPACITY,
            "materialized snapshot cache must stay within capacity, got {len}"
        );
        materialized_snapshot_cache()
            .lock()
            .expect("cache")
            .retain(|path, _| !path.starts_with("/sinomo-kv-cap-test"));
    }

    #[test]
    fn kv_read_caches_retain_recent_entries_at_capacity() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        materialized_snapshot_cache().lock().expect("cache").clear();
        raft_view_cache().lock().expect("raft cache").clear();
        hard_state_cache().lock().expect("hard-state cache").clear();
        KV_READ_CACHE_CLOCK.store(1, Ordering::Relaxed);

        let snapshot = Arc::new(InProcessKvStore::new().snapshot().expect("snapshot"));
        let raft_view =
            Arc::new(RaftLocalReadView::from_snapshot_for_test(&snapshot).expect("raft read view"));
        let hard_state = RaftHardState::default();
        let cache_node_id = NodeId::from_legacy_named("node_kv_read_cache_lru").expect("node id");
        let mtime = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(2_000));
        for index in 0..FILE_CACHE_CAPACITY.saturating_sub(1) {
            cache_store_snapshot(
                &PathBuf::from(format!("/sinomo-kv-lru-test/100-quiet-{index:04}.sobj")),
                FileIdentity {
                    mtime,
                    len: 1,
                    ino: (index + 1) as u64,
                },
                snapshot.clone(),
            );
            cache_store_hard_state(
                &PathBuf::from(format!(
                    "/sinomo-kv-lru-test/100-quiet-hard-{index:04}.sobj"
                )),
                None,
                hard_state.clone(),
            );
            let quiet_paths =
                KvWalPaths::new(format!("/sinomo-kv-lru-test/100-quiet-raft-{index:04}"));
            cache_store_raft_view(
                &quiet_paths,
                cache_node_id.clone(),
                RaftViewIdentity {
                    root: None,
                    lock: None,
                    hard_state: None,
                    wal: None,
                    snapshot: None,
                },
                raft_view.clone(),
            );
        }

        let hot_snapshot_path = PathBuf::from("/sinomo-kv-lru-test/000-hot.sobj");
        let hot_snapshot_identity = FileIdentity {
            mtime,
            len: 1,
            ino: (FILE_CACHE_CAPACITY + 1) as u64,
        };
        cache_store_snapshot(&hot_snapshot_path, hot_snapshot_identity, snapshot.clone());
        let hot_hard_state_path = PathBuf::from("/sinomo-kv-lru-test/000-hot-hard.sobj");
        let hot_hard_state_identity = None;
        cache_store_hard_state(
            &hot_hard_state_path,
            hot_hard_state_identity,
            hard_state.clone(),
        );
        let hot_raft_paths = KvWalPaths::new("/sinomo-kv-lru-test/000-hot-raft");
        let hot_raft_identity = RaftViewIdentity {
            root: None,
            lock: None,
            hard_state: None,
            wal: None,
            snapshot: None,
        };
        cache_store_raft_view(
            &hot_raft_paths,
            cache_node_id.clone(),
            hot_raft_identity,
            raft_view.clone(),
        );

        assert!(
            cache_lookup_snapshot(&hot_snapshot_path, hot_snapshot_identity).is_some(),
            "looking up the hot materialized snapshot should refresh its recency"
        );
        assert!(
            cache_lookup_hard_state(&hot_hard_state_path, hot_hard_state_identity).is_some(),
            "looking up the hot hard-state cache entry should refresh its recency"
        );
        assert!(
            cache_lookup_raft_view(&hot_raft_paths, &cache_node_id, hot_raft_identity).is_some(),
            "looking up the hot raft view should refresh its recency"
        );

        cache_store_snapshot(
            &PathBuf::from("/sinomo-kv-lru-test/999-extra.sobj"),
            FileIdentity {
                mtime,
                len: 1,
                ino: (FILE_CACHE_CAPACITY + 2) as u64,
            },
            snapshot.clone(),
        );
        cache_store_hard_state(
            &PathBuf::from("/sinomo-kv-lru-test/999-extra-hard.sobj"),
            None,
            hard_state,
        );
        cache_store_raft_view(
            &KvWalPaths::new("/sinomo-kv-lru-test/999-extra-raft"),
            cache_node_id.clone(),
            hot_raft_identity,
            raft_view,
        );

        assert!(
            cache_lookup_snapshot(&hot_snapshot_path, hot_snapshot_identity).is_some(),
            "recent materialized snapshot cache entry should survive capacity churn"
        );
        assert!(
            cache_lookup_hard_state(&hot_hard_state_path, hot_hard_state_identity).is_some(),
            "recent hard-state cache entry should survive capacity churn"
        );
        assert!(
            cache_lookup_raft_view(&hot_raft_paths, &cache_node_id, hot_raft_identity).is_some(),
            "recent raft-view cache entry should survive capacity churn"
        );
        materialized_snapshot_cache()
            .lock()
            .expect("cache")
            .retain(|path, _| !path.starts_with("/sinomo-kv-lru-test"));
        raft_view_cache()
            .lock()
            .expect("raft cache")
            .retain(|path, _| !path.starts_with("/sinomo-kv-lru-test"));
        hard_state_cache()
            .lock()
            .expect("hard-state cache")
            .retain(|path, _| !path.starts_with("/sinomo-kv-lru-test"));
    }

    #[test]
    fn raft_view_cache_enforces_dedicated_count_and_estimated_byte_bounds() {
        let _guard = KV_READ_CACHE_TEST_MUTEX.lock().expect("cache mutex");
        raft_view_cache().lock().expect("raft cache").clear();
        KV_READ_CACHE_CLOCK.store(1, Ordering::Relaxed);

        let snapshot = Arc::new(InProcessKvStore::new().snapshot().expect("snapshot"));
        let view = Arc::new(
            RaftLocalReadView::from_snapshot_for_test(&snapshot).expect("empty indexed view"),
        );
        let node_id = NodeId::from_legacy_named("node_raft_view_cache_bounds").expect("node");
        let identity_with_snapshot_bytes = |len: u64, ino: u64| RaftViewIdentity {
            root: None,
            lock: None,
            hard_state: None,
            wal: None,
            snapshot: Some(FileIdentity {
                mtime: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(3_000)),
                len,
                ino,
            }),
        };

        for index in 0..=RAFT_VIEW_CACHE_CAPACITY {
            let paths = KvWalPaths::new(format!("/sinomo-kv-raft-view-count/{index:02}"));
            cache_store_raft_view(
                &paths,
                node_id.clone(),
                RaftViewIdentity {
                    root: None,
                    lock: None,
                    hard_state: None,
                    wal: None,
                    snapshot: None,
                },
                Arc::clone(&view),
            );
        }
        {
            let cache = raft_view_cache().lock().expect("raft cache");
            assert_eq!(cache.len(), RAFT_VIEW_CACHE_CAPACITY);
            assert!(
                !cache.contains_key(Path::new("/sinomo-kv-raft-view-count/00")),
                "count pressure must evict the oldest full-store view"
            );
            assert!(cache.contains_key(&PathBuf::from(format!(
                "/sinomo-kv-raft-view-count/{:02}",
                RAFT_VIEW_CACHE_CAPACITY
            ))));
        }

        raft_view_cache().lock().expect("raft cache").clear();
        let per_entry_estimate = RAFT_VIEW_CACHE_MAX_ESTIMATED_BYTES / 2;
        let durable_len = per_entry_estimate / RAFT_VIEW_CACHE_DURABLE_EXPANSION_FACTOR;
        for index in 0..3_u64 {
            cache_store_raft_view(
                &KvWalPaths::new(format!("/sinomo-kv-raft-view-bytes/{index}")),
                node_id.clone(),
                identity_with_snapshot_bytes(durable_len, index + 1),
                Arc::clone(&view),
            );
        }
        {
            let cache = raft_view_cache().lock().expect("raft cache");
            let retained_bytes = cache.values().fold(0_u64, |total, entry| {
                total.saturating_add(entry.estimated_bytes)
            });
            assert_eq!(cache.len(), 2);
            assert!(retained_bytes <= RAFT_VIEW_CACHE_MAX_ESTIMATED_BYTES);
            assert!(
                !cache.contains_key(Path::new("/sinomo-kv-raft-view-bytes/0")),
                "byte pressure must use LRU eviction"
            );
        }

        let oversized = KvWalPaths::new("/sinomo-kv-raft-view-oversized");
        cache_store_raft_view(
            &oversized,
            node_id,
            identity_with_snapshot_bytes(
                RAFT_VIEW_CACHE_MAX_ESTIMATED_BYTES / RAFT_VIEW_CACHE_DURABLE_EXPANSION_FACTOR + 1,
                99,
            ),
            view,
        );
        assert!(
            !raft_view_cache()
                .lock()
                .expect("raft cache")
                .contains_key(&oversized.root),
            "one oversized full-store view must not bypass the global byte budget"
        );
        raft_view_cache().lock().expect("raft cache").clear();
    }

    #[test]
    fn concurrent_write_object_file_to_same_path_is_safe() {
        let root = temp_raft_root("kv-concurrent-object-file");
        std::fs::create_dir_all(&root).expect("root");
        let path = root.join("object.sobj");
        let value: Vec<u32> = vec![7, 8, 9, 10];

        let threads = 8usize;
        let writes_per_thread = 32usize;
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let mut handles = Vec::new();
        for _ in 0..threads {
            let path = path.clone();
            let value = value.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..writes_per_thread {
                    write_object_file(&path, &value).expect("write object file");
                }
            }));
        }
        for handle in handles {
            handle.join().expect("writer thread");
        }

        let read: Vec<u32> = read_object_file(&path).expect("read object file");
        assert_eq!(
            read, value,
            "concurrent identical writes must leave valid, complete content"
        );
        let leftover: Vec<_> = std::fs::read_dir(&root)
            .expect("read dir")
            .filter_map(|entry| entry.ok())
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.contains(".tmp-"))
            })
            .collect();
        assert!(
            leftover.is_empty(),
            "no temporary object files should remain, found {leftover:?}"
        );
    }

    #[test]
    fn windows_kv_snapshot_cross_process_read_write() {
        let root = temp_raft_root("sinomo-kv-windows-cross-process-snapshot");
        let executable = std::env::current_exe().expect("current test executable");
        let spawn_worker = |role: &str| {
            std::process::Command::new(&executable)
                .args([
                    "--ignored",
                    "--exact",
                    "tests::windows_kv_snapshot_subprocess_worker",
                    "--test-threads=1",
                ])
                .env("SINOMO_KV_CROSS_PROCESS_ROOT", root.as_os_str())
                .env("SINOMO_KV_CROSS_PROCESS_ROLE", role)
                .spawn()
                .unwrap_or_else(|error| panic!("spawn {role} snapshot worker: {error}"))
        };

        let mut reader = spawn_worker("reader");
        let mut writer = spawn_worker("writer");
        let writer_status = writer.wait().expect("wait for writer process");
        let reader_status = reader.wait().expect("wait for reader process");
        assert!(writer_status.success(), "writer failed: {writer_status}");
        assert!(reader_status.success(), "reader failed: {reader_status}");

        let snapshot = read_cluster_kv_cached_snapshot(&ClusterKvPaths::new(&root))
            .expect("read final cross-process snapshot");
        assert_eq!(
            snapshot
                .get("/cross-process/value")
                .expect("final cross-process value")
                .value,
            63_u64.to_le_bytes()
        );
    }

    #[test]
    #[ignore = "subprocess helper for windows_kv_snapshot_cross_process_read_write"]
    fn windows_kv_snapshot_subprocess_worker() {
        let Some(root) = std::env::var_os("SINOMO_KV_CROSS_PROCESS_ROOT") else {
            return;
        };
        let role = std::env::var("SINOMO_KV_CROSS_PROCESS_ROLE").expect("worker role");
        let paths = ClusterKvPaths::new(PathBuf::from(root));
        match role.as_str() {
            "writer" => {
                let mut store = InProcessKvStore::new();
                for revision in 0_u64..64 {
                    store
                        .put(
                            "/cross-process/value",
                            revision.to_le_bytes().to_vec(),
                            None,
                        )
                        .expect("advance snapshot value");
                    write_cluster_kv_snapshot(&paths, &store.snapshot().expect("snapshot"))
                        .expect("publish snapshot from writer process");
                    std::thread::yield_now();
                }
            }
            "reader" => {
                let deadline = Instant::now() + Duration::from_secs(20);
                let mut observed_revision = KvRevision::ZERO;
                loop {
                    match read_cluster_kv_cached_snapshot(&paths) {
                        Ok(snapshot) => {
                            assert!(
                                snapshot.revision >= observed_revision,
                                "cross-process reads must not move backwards"
                            );
                            observed_revision = snapshot.revision;
                            if snapshot
                                .get("/cross-process/value")
                                .is_some_and(|entry| entry.value == 63_u64.to_le_bytes())
                            {
                                break;
                            }
                        }
                        Err(KvError::Io { .. }) => {}
                        Err(error) => panic!("cross-process snapshot read failed: {error}"),
                    }
                    assert!(
                        Instant::now() < deadline,
                        "reader did not observe the writer's final snapshot"
                    );
                    std::thread::yield_now();
                }
            }
            other => panic!("unknown cross-process worker role {other}"),
        }
    }

    #[test]
    fn resident_four_prefix_read_avoids_full_snapshot_and_keeps_no_effect_replay() {
        let root = temp_raft_root("native-four-prefix-no-full-memo");
        let node = NodeId::generate();
        let paths = ClusterKvPaths::new(root.to_path_buf());
        let store = ClusterKvRaftStore::new(
            paths.clone(),
            ClusterKvRaftCompactionPolicy {
                max_snapshot_bytes: u64::MAX,
                max_snapshot_events: MAX_CLUSTER_KV_RAFT_SNAPSHOT_EVENTS,
            },
        );
        let prefixes = [
            "/cluster/members/",
            "/cluster/endpoints/",
            "/cluster/policy/capabilities/",
            "/cluster/network/connectivity/",
        ];
        for prefix in prefixes {
            store
                .append_command_with_response_and_publish_report(
                    &node,
                    KvCommand::Op(KvOp::Put {
                        key: format!("{prefix}actual"),
                        value: b"native-row".to_vec(),
                        lease_id: None,
                    }),
                    |_| false,
                )
                .unwrap();
        }
        let put = KvCommand::Op(KvOp::Put {
            key: "/directory/native-memo".into(),
            value: vec![7; 4096],
            lease_id: None,
        });
        let before = store
            .append_command_with_response_and_publish_report(&node, put.clone(), |_| false)
            .unwrap()
            .0
            .snapshot;
        let request = KvCommandRequest::new(KvRequestId::generate(), put);
        let after = store
            .append_request_with_response(&node, request.clone())
            .unwrap()
            .snapshot;
        assert_eq!(
            before.revision, after.revision,
            "real committed semantic no-effect keeps KV revision"
        );
        assert!(after.committed_requests.len() > before.committed_requests.len());
        reset_complete_snapshot_materializations_for_test();
        let cut = with_cluster_kv_resident_read_projection(
            &paths.raft_wal_paths(&node),
            &node,
            |projection| {
                let mut rows = Vec::new();
                for prefix in prefixes {
                    rows.extend(
                        projection
                            .read_index_prefix_limited_by_payload_bytes(
                                prefix,
                                CLUSTER_KV_RANGE_PREFIX_MAX_ENTRIES,
                                usize::MAX,
                            )
                            .unwrap(),
                    );
                }
                (
                    rows,
                    projection.read_index_request_outcome(&request.request_id),
                )
            },
        )
        .expect("actual canonical resident owner")
        .unwrap();
        assert_eq!(cut.value.0.len(), 4);
        assert_eq!(
            complete_snapshot_materializations_for_test(),
            0,
            "bounded borrowed prefix reads never build the complete snapshot/memo"
        );
        let KvRequestOutcome::Committed(actual) = cut.value.1.unwrap() else {
            panic!("actual current native memo must remain committed");
        };
        assert_eq!(actual.request_id, request.request_id);
        let full = read_cluster_kv_local_snapshot(&paths, &node).unwrap().value;
        assert_eq!(
            full.committed_requests, after.committed_requests,
            "full native snapshot retains every current dedup response"
        );
        assert_eq!(full.expired_requests, after.expired_requests);
        assert_eq!(
            complete_snapshot_materializations_for_test(),
            1,
            "the explicit full snapshot still materializes its full record"
        );
        match store
            .append_request_uncommitted_or_replay(&node, request)
            .unwrap()
        {
            ClusterKvRaftUncommittedAppend::CommittedReplay { record, .. } => {
                assert_eq!(record, actual)
            }
            other => {
                panic!("exact original native request must replay committed outcome: {other:?}")
            }
        }
    }

    fn temp_raft_root(prefix: &str) -> sinomo_testdir::TestDir {
        sinomo_testdir::TestDir::new(prefix)
    }
}

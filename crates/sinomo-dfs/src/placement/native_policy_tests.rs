use super::*;
use crate::DfsMetadataBackend;

fn native_current_policy_fixture(
    label: &str,
) -> (
    crate::test_support::DfsTestRuntime,
    NetworkedDfsService<crate::DfsNodeTransport>,
    DfsObjectMetadata,
    DfsPlacementReconciliationJob,
) {
    native_current_policy_fixture_with_nodes(label, 3)
}

pub(super) fn native_current_policy_fixture_with_nodes(
    label: &str,
    node_count: usize,
) -> (
    crate::test_support::DfsTestRuntime,
    NetworkedDfsService<crate::DfsNodeTransport>,
    DfsObjectMetadata,
    DfsPlacementReconciliationJob,
) {
    let path = "/services/native-policy-preservation/file.bin";
    let (runtime, mut service, _) =
        crate::test_support::current_native_metadata_service(label, node_count, path).unwrap();
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(label, node_count);
    let expected_nodes = nodes.iter().cloned().collect::<BTreeSet<_>>();
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    let candidates = loop {
        let candidates = service.placement_content_candidates().unwrap();
        if candidates
            .iter()
            .map(|candidate| candidate.node_id.clone())
            .collect::<BTreeSet<_>>()
            == expected_nodes
        {
            break candidates;
        }
        assert!(
            Instant::now() < deadline,
            "actual native content roster incomplete"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    service
        .posix_mkdir_all("/services/native-policy-preservation")
        .unwrap();
    let written = service
        .posix_write_file(
            path,
            b"committed W2 N3 policy must survive ordinary reconciliation",
            crate::DfsWriteOptions {
                policy: DfsReplicationPolicy::new(2, 3).unwrap(),
                replica_candidates: nodes,
                wait_for_commit: true,
                foreground_replica_repair: true,
            },
        )
        .unwrap();
    let object = service
        .current_read_object_metadata_distributed(&written.object_id)
        .unwrap();
    // Placement planning reads the written version's durable W/N from the
    // actual metadata owner; the delegating writer keeps no store.
    drop(service);
    let mut service = runtime.metadata_primary_service(path).unwrap();
    let version = service
        .metadata_backend()
        .unwrap()
        .get_version(&object.object_id, &object.version)
        .unwrap()
        .unwrap();
    assert_eq!(version.content_hash, object.content_hash);
    let durable = version.content_durability.unwrap();
    assert_eq!(
        (
            durable.policy.min_commit_replicas,
            durable.policy.desired_replicas
        ),
        (2, 3),
        "the BEFORE prerequisite is an actual committed W2/N3 version"
    );
    assert_eq!(durable.desired_replica_node_ids.len(), 3);
    let config = service.current_placement_file_system_config().unwrap();
    assert!(
        !config
            .subtree_policies
            .iter()
            .any(|rule| placement_rule_matches(rule, path))
    );
    // Build only ordinary planning DATA from the real config and roster. No
    // job, policy override, telemetry, receipt or authority is installed here.
    // R93 exercised the common planner with manual planning DATA. Adaptive
    // qualification now uses a genuine published native observation instead.
    let root_observer = runtime.client(&config.owner_node_id).unwrap();
    let snapshot = loop {
        if let Some(snapshot) = root_observer.placement_snapshot_cache.snapshot()
            && snapshot.primary_node_id == config.owner_node_id
            && !snapshot.nodes.is_empty()
            && time::OffsetDateTime::now_utc() <= snapshot.expires_at
        {
            break (*snapshot).clone();
        }
        assert!(
            Instant::now() < deadline,
            "actual native root placement observation was unavailable"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    drop(root_observer);
    let job = crate::control_plane::build_adaptive_placement_reconciliation_job(
        sinomo_core::Id::generate().to_string(),
        &config,
        "/".to_string(),
        DfsPlacementScope::Subtree,
        BTreeSet::new(),
        candidates,
        snapshot,
        crate::DfsAdaptivePlacementBudget::default(),
        0,
        dfs_now_unix_nanos(),
    )
    .unwrap();
    (runtime, service, object, job)
}

#[test]
fn native_no_override_reconciliation_preserves_current_w2_n3() {
    let (runtime, service, object, job) =
        native_current_policy_fixture("native-no-override-current-w2-n3");
    let planned = service.reconciliation_placement_for_object_with_pins(
        &job.accepted_config,
        &runtime.metadata_shards().unwrap(),
        &job,
        &object,
        &[],
    );
    drop(service);
    runtime.close().unwrap();
    let (_, replication, placement) = planned.unwrap();
    eprintln!(
        "NATIVE_NO_OVERRIDE_POLICY original_w=2 original_n=3 planned_w={} planned_n={} targets={}",
        replication.min_commit_replicas,
        replication.desired_replicas,
        placement.plan.desired_replica_nodes.len()
    );
    assert_eq!(
        (
            replication.min_commit_replicas,
            replication.desired_replicas
        ),
        (2, 3),
        "no managed override may reduce the actual current version's W/N"
    );
    assert_eq!(placement.plan.desired_replica_nodes.len(), 3);
}

#[test]
fn native_adaptive_candidate_shortage_cannot_lower_current_w2_n3() {
    let (runtime, service, object, mut job) =
        native_current_policy_fixture("native-adaptive-short-roster-w2-n3");
    // A smaller planning input uses only real advertisements. It is not
    // published as membership or claimed to be an actual node outage.
    job.candidate_snapshot.pop().unwrap();
    let resolved = service
        .resolved_current_object_placement_policy(&job.accepted_config, &object, 2, Some(&job))
        .unwrap();
    let planned = service.reconciliation_placement_for_object_with_pins(
        &job.accepted_config,
        &runtime.metadata_shards().unwrap(),
        &job,
        &object,
        &[],
    );
    drop(service);
    runtime.close().unwrap();
    assert_eq!(
        (
            resolved.policy.min_commit_replicas,
            resolved.policy.desired_replicas
        ),
        (2, 3)
    );
    assert!(matches!(
        planned,
        Err(DfsError::InvalidReplicationPolicy { .. })
    ));
}

#[test]
fn native_explicit_policy_still_overrides_current_durability() {
    let (runtime, service, object, observed) =
        native_current_policy_fixture("native-explicit-policy-current-durability");
    let mut policy = DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 1).unwrap();
    policy.required_node_ids.push(service.node_id().clone());
    let applied = runtime
        .apply_placement_policy(
            service.node_id(),
            &object.path,
            DfsPlacementScope::SelfOnly,
            policy,
        )
        .unwrap();
    let adaptive = crate::control_plane::build_adaptive_placement_reconciliation_job(
        sinomo_core::Id::generate().to_string(),
        &applied.accepted_config,
        object.path.clone(),
        DfsPlacementScope::SelfOnly,
        BTreeSet::new(),
        applied.candidate_snapshot.clone(),
        observed.placement_snapshot.unwrap(),
        crate::DfsAdaptivePlacementBudget::default(),
        0,
        dfs_now_unix_nanos(),
    )
    .unwrap();
    let planned = service.reconciliation_placement_for_object_with_pins(
        &adaptive.accepted_config,
        &runtime.metadata_shards().unwrap(),
        &adaptive,
        &object,
        &[],
    );
    let original = service
        .metadata_backend()
        .unwrap()
        .get_version(&object.object_id, &object.version)
        .unwrap()
        .unwrap()
        .content_durability
        .unwrap();
    drop(service);
    runtime.close().unwrap();
    let (_, replication, placement) = planned.unwrap();
    assert_eq!(
        (
            replication.min_commit_replicas,
            replication.desired_replicas
        ),
        (1, 1)
    );
    assert_eq!(placement.plan.desired_replica_nodes.len(), 1);
    assert_eq!(
        (
            original.policy.min_commit_replicas,
            original.policy.desired_replicas
        ),
        (2, 3)
    );
}

#[test]
fn native_manual_clear_keeps_its_reviewed_default_plan() {
    let (runtime, service, object, observed) =
        native_current_policy_fixture("native-manual-clear-reviewed-default");
    let policy = DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 1).unwrap();
    runtime
        .apply_placement_policy(
            service.node_id(),
            &object.path,
            DfsPlacementScope::SelfOnly,
            policy,
        )
        .unwrap();
    let control = runtime.shared_control_plane().unwrap();
    let expected = control.with_client(|kv| {
        DfsControlPlaneStore::new(kv.as_mut())
            .get_file_system_config(&object.file_system_id)
            .unwrap()
            .unwrap()
    });
    let mut cleared = expected.clone();
    crate::browser_service::mutate_daemon_dfs_browser_placement_config(
        &mut cleared,
        &object.path,
        DfsPlacementScope::SelfOnly,
        None,
    )
    .unwrap();
    let metadata_shards = runtime.metadata_shards().unwrap();
    let preview = preview_placement_with_snapshot_and_unavailable_nodes(
        &cleared,
        &metadata_shards,
        &object.path,
        object.object_id.clone(),
        object.version.clone(),
        object.policy.clone(),
        service.node_id().clone(),
        object.current_locations.clone(),
        observed.candidate_snapshot.clone(),
        None,
        DfsPlacementScope::SelfOnly,
        observed.placement_snapshot.as_ref(),
        &[],
        &BTreeSet::new(),
    )
    .unwrap();
    let manual = crate::control_plane::build_placement_reconciliation_job(
        sinomo_core::Id::generate().to_string(),
        &cleared,
        object.path.clone(),
        DfsPlacementScope::SelfOnly,
        BTreeSet::new(),
        observed.candidate_snapshot,
        observed.placement_snapshot,
        dfs_now_unix_nanos(),
    )
    .unwrap();
    assert!(!manual.adaptive);
    assert!(control.with_client(|kv| {
        DfsControlPlaneStore::new(kv.as_mut())
            .compare_and_put_placement_update(&expected, &cleared, &manual)
            .unwrap()
            .is_some()
    }));
    let planned = service.reconciliation_placement_for_object_with_pins(
        &manual.accepted_config,
        &metadata_shards,
        &manual,
        &object,
        &[],
    );
    drop(control);
    drop(service);
    runtime.close().unwrap();
    let (resolved, replication, placement) = planned.unwrap();
    assert_eq!(resolved.policy, preview.resolved.policy);
    assert_eq!(
        (
            replication.min_commit_replicas,
            replication.desired_replicas
        ),
        (1, 2)
    );
    assert_eq!(
        placement.plan.desired_replica_nodes,
        preview.placement.plan.desired_replica_nodes
    );
}

struct PlacementBirthCut {
    object: DfsObjectMetadata,
    prior: crate::DfsWriteIntentRecord,
    current: crate::DfsWriteIntentRecord,
    exact: crate::DfsContentDurability,
    global_error: String,
}

struct PlacementBirthCapture {
    prior_intent_id: String,
    cut: std::sync::Mutex<Option<Result<PlacementBirthCut, String>>>,
}

static PLACEMENT_BIRTH_INTERRUPTS: std::sync::LazyLock<
    std::sync::Mutex<BTreeMap<String, std::sync::Arc<PlacementBirthCapture>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(BTreeMap::new()));

pub(super) fn interrupt_after_placement_birth<T: DfsMessageTransport>(
    service: &NetworkedDfsService<T>,
    intent: &DistributedWriteIntent,
) -> Result<(), DfsError> {
    // Consume only this exact generated identity. Later ordinary continuation
    // cannot encounter a persistent fault or a second test-induced failure.
    let capture = PLACEMENT_BIRTH_INTERRUPTS
        .lock()
        .unwrap()
        .remove(&intent.intent_id);
    let Some(capture) = capture else {
        return Ok(());
    };
    let cut = (|| -> Result<PlacementBirthCut, DfsError> {
        let missing = || DfsError::Metadata {
            message: "native placement birth cut is incomplete".into(),
        };
        let backend = service.metadata_backend().ok_or_else(missing)?;
        let object = backend.get_object(&intent.object_id)?.ok_or_else(missing)?;
        let prior = backend
            .get_intent(&object.object_id, &capture.prior_intent_id)?
            .ok_or_else(missing)?;
        let current = backend
            .get_intent(&object.object_id, &intent.intent_id)?
            .ok_or_else(missing)?;
        if backend
            .get_intent_receipt(&object.object_id, &prior.intent_id)?
            .is_some()
            || backend
                .get_intent_receipt(&object.object_id, &current.intent_id)?
                .is_some()
        {
            return Err(missing());
        }
        let global_error = match crate::content_durability::current_content_durability_from_backend(
            backend, &object,
        ) {
            Err(error) => error.to_string(),
            Ok(_) => {
                return Err(DfsError::Metadata {
                    message: "native publication cut did not expose two current owners".into(),
                });
            }
        };
        let exact =
            crate::content_durability::current_placement_durability_for_intent_from_backend(
                backend,
                &object,
                &intent.intent_id,
            )?
            .ok_or_else(missing)?;
        Ok(PlacementBirthCut {
            object,
            prior,
            current,
            exact,
            global_error,
        })
    })()
    .map_err(|error| error.to_string());
    *capture.cut.lock().unwrap() = Some(cut);
    Err(DfsError::Metadata {
        message: "test interruption after committed placement birth".into(),
    })
}

#[derive(Clone)]
struct PlacementReadPruneSelection {
    node_id: NodeId,
    object_id: DfsObjectId,
    version: DfsVersion,
    content_hash: Option<String>,
}

static PLACEMENT_READ_PRUNE_CAPTURES: std::sync::LazyLock<
    std::sync::Mutex<BTreeMap<String, PlacementReadPruneSelection>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(BTreeMap::new()));

fn selected_read_prune_capture<T: DfsMessageTransport>(
    service: &NetworkedDfsService<T>,
    object: &DfsObjectMetadata,
) -> Option<(String, PlacementReadPruneSelection)> {
    PLACEMENT_READ_PRUNE_CAPTURES
        .lock()
        .unwrap()
        .iter()
        .find_map(|(intent, selected)| {
            (selected.node_id == *service.node_id()
                && selected.object_id == object.object_id
                && selected.version == object.version
                && selected.content_hash == object.content_hash)
                .then(|| (intent.clone(), selected.clone()))
        })
}

pub(super) fn read_prune_capture_selected<T: DfsMessageTransport>(
    service: &NetworkedDfsService<T>,
    object: &DfsObjectMetadata,
) -> bool {
    selected_read_prune_capture(service, object).is_some()
}

pub(super) fn capture_read_prune<T: DfsMessageTransport>(
    service: &NetworkedDfsService<T>,
    backend_object: Option<&DfsObjectMetadata>,
    before: &[NodeId],
    filtered: &DfsObjectMetadata,
) {
    let Some((intent_id, selected)) = selected_read_prune_capture(service, filtered) else {
        return;
    };
    let pruned = service
        .reads
        .transient_remote_read_pruned_locations
        .get(&(
            selected.object_id.clone(),
            selected.version.clone(),
            selected.content_hash.clone(),
        ))
        .cloned()
        .unwrap_or_default();
    if !pruned.contains(&selected.node_id)
        || !before.contains(&selected.node_id)
        || filtered.current_locations.contains(&selected.node_id)
    {
        return;
    }
    // Observe the existing read, not a second current_read/namespace operation.
    // The map lock is never held while the actual backend is inspected.
    let observed = (|| -> Result<Option<serde_json::Value>, DfsError> {
        let Some(raw) = backend_object else {
            return Ok(None);
        };
        if raw.object_id != selected.object_id
            || raw.version != selected.version
            || raw.content_hash != selected.content_hash
            || !raw.current_locations.contains(&selected.node_id)
        {
            return Ok(None);
        }
        let Some(backend) = service.metadata_backend() else {
            return Ok(None);
        };
        let Some(owner) = backend.get_intent(&selected.object_id, &intent_id)? else {
            return Ok(None);
        };
        if !owner.publication.is_current()
            || owner.status != crate::DfsWriteIntentStatus::Committed
            || owner.target_version != selected.version
            || owner.content_hash != selected.content_hash
            || !owner.desired_replica_node_ids.contains(&selected.node_id)
        {
            return Ok(None);
        }
        let receipts = backend.receipts_for_version(&selected.object_id, &selected.version)?;
        let positive = receipts
            .iter()
            .filter(|receipt| {
                receipt.receipt.file_system_id == raw.file_system_id
                    && receipt.receipt.object_id == selected.object_id
                    && receipt.receipt.committed_version == selected.version
                    && receipt.replica_node_id == selected.node_id
                    && receipt.content_hash == selected.content_hash
            })
            .collect::<Vec<_>>();
        if positive.is_empty() {
            return Ok(None);
        }
        Ok(Some(serde_json::json!({
            "status": "observed",
            "intent_id": intent_id,
            "node_id": selected.node_id,
            "object_id": selected.object_id,
            "version": selected.version,
            "content_hash": selected.content_hash,
            "raw_backend_locations": raw.current_locations,
            "locations_before_prune": before,
            "filtered_locations": filtered.current_locations,
            "exact_prune_set": pruned,
            "positive_receipts": positive,
            "desired_replica_nodes": owner.desired_replica_node_ids,
            "qualification": "actual read projection suppressed a raw/receipt-backed exact target; no invalidation or extra namespace read"
        })))
    })();
    let record = match observed {
        Ok(Some(record)) => record,
        Ok(None) => return,
        Err(error) => {
            serde_json::json!({"status":"unavailable", "intent_id":intent_id, "error":error.to_string()})
        }
    };
    if PLACEMENT_READ_PRUNE_CAPTURES
        .lock()
        .unwrap()
        .remove(&intent_id)
        .is_some()
    {
        eprintln!("NATIVE_RESTORED_TARGET_PRUNE {}", record);
    }
}

struct PlacementBirthInterrupt {
    intent_id: String,
    capture: std::sync::Arc<PlacementBirthCapture>,
}

impl PlacementBirthInterrupt {
    fn new(
        intent_id: String,
        prior_intent_id: String,
        restored_node: &NodeId,
        object: &DfsObjectMetadata,
    ) -> Self {
        assert!(
            PLACEMENT_READ_PRUNE_CAPTURES
                .lock()
                .unwrap()
                .insert(
                    intent_id.clone(),
                    PlacementReadPruneSelection {
                        node_id: restored_node.clone(),
                        object_id: object.object_id.clone(),
                        version: object.version.clone(),
                        content_hash: object.content_hash.clone(),
                    },
                )
                .is_none()
        );
        let capture = std::sync::Arc::new(PlacementBirthCapture {
            prior_intent_id,
            cut: std::sync::Mutex::new(None),
        });
        assert!(
            PLACEMENT_BIRTH_INTERRUPTS
                .lock()
                .unwrap()
                .insert(intent_id.clone(), capture.clone())
                .is_none()
        );
        Self { intent_id, capture }
    }
    fn reached(&self) -> bool {
        self.capture.cut.lock().unwrap().is_some()
    }
    fn take(&self) -> PlacementBirthCut {
        self.capture.cut.lock().unwrap().take().unwrap().unwrap()
    }
}

impl Drop for PlacementBirthInterrupt {
    fn drop(&mut self) {
        PLACEMENT_READ_PRUNE_CAPTURES
            .lock()
            .unwrap()
            .remove(&self.intent_id);
        PLACEMENT_BIRTH_INTERRUPTS
            .lock()
            .unwrap()
            .remove(&self.intent_id);
    }
}

#[test]
fn native_two_current_owners_resume_the_exact_adaptive_job_after_interrupted_birth() {
    let (runtime, service, object, observed) =
        native_current_policy_fixture_with_nodes("native-two-current-placement-owners", 4);
    let primary = service.node_id().clone();
    let config = observed.accepted_config.clone();
    let coordinator = config.owner_node_id.clone();
    let original_durability = service
        .metadata_backend()
        .unwrap()
        .get_version(&object.object_id, &object.version)
        .unwrap()
        .unwrap()
        .content_durability
        .unwrap();
    assert_eq!(original_durability.desired_replica_node_ids.len(), 3);
    let first_excluded = &original_durability.desired_replica_node_ids[0];
    let second_excluded = &original_durability.desired_replica_node_ids[1];
    let candidates_a = observed
        .candidate_snapshot
        .iter()
        .filter(|node| &node.node_id != first_excluded)
        .cloned()
        .collect::<Vec<_>>();
    let candidates_b = observed
        .candidate_snapshot
        .iter()
        .filter(|node| &node.node_id != second_excluded)
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(candidates_a.len(), 3);
    assert_eq!(candidates_b.len(), 3);
    assert_ne!(candidates_a, candidates_b);
    let make_job = |candidates, path: &str, scope| {
        crate::control_plane::build_adaptive_placement_reconciliation_job(
            sinomo_core::Id::generate().to_string(),
            &config,
            path.to_owned(),
            scope,
            BTreeSet::new(),
            candidates,
            observed.placement_snapshot.clone().unwrap(),
            crate::DfsAdaptivePlacementBudget::default(),
            0,
            dfs_now_unix_nanos(),
        )
        .unwrap()
    };
    let prior = make_job(candidates_a, &object.path, DfsPlacementScope::SelfOnly);
    let prior_intent_id = format!(
        "placement:{}:{}:{}",
        prior.job_id, object.object_id, object.version
    );
    let control = runtime.shared_control_plane().unwrap();
    drop(service);
    // The test publishes its own placement updates while the nodes'
    // maintenance runs. A write that finds the placement permit held by that
    // maintenance waits for the permit's release and runs again.
    let put_placement_update = |job: &DfsPlacementReconciliationJob| {
        let key = crate::placement_authority_permit_key(&config.file_system_id);
        let release_deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let mut publication = runtime.authority_publication(&primary).unwrap();
            let before = crate::placement::placement_permit_publication_revision(
                &publication.borrow_and_update(),
                &key,
            );
            match control.with_client(|kv| {
                DfsControlPlaneStore::new(kv.as_mut())
                    .compare_and_put_placement_update(&config, &config, job)
            }) {
                Err(sinomo_core::kv::KvError::Busy { path }) if path.starts_with(&key) => {
                    assert!(
                        runtime.wait_for_placement_permit_release(
                            publication,
                            before,
                            release_deadline
                        ),
                        "the placement permit's holder never released it"
                    );
                }
                result => break result.unwrap().is_some(),
            }
        }
    };
    assert!(put_placement_update(&prior));
    let repair_evidence = || {
        let attempts = crate::repair_executor::repair_executor_status_sample(
            &runtime.data_dir(&primary).root(),
            16,
        );
        let deliveries = runtime
            .rpc_observations()
            .into_iter()
            .rev()
            .filter(|call| call.route == crate::DFS_DATA_REPAIR_REPLICA_ROUTE)
            .take(12)
            .map(|call| (call.source, call.target, call.phase, call.outcome_error))
            .collect::<Vec<_>>();
        (attempts, deliveries)
    };
    let shard = crate::select_metadata_shard_config_for_path(
        &object.file_system_id,
        &runtime.metadata_shards().unwrap(),
        &object.path,
    )
    .unwrap()
    .unwrap();
    assert_eq!(shard.primary_node_id, primary);
    let shard_id = crate::DfsMetadataShardId::new(shard.shard_id);
    let objects = BTreeSet::from([object.object_id.clone()]);
    let finish_job = |job_id: &str, intent_id: &str, deadline: Instant| {
        // The scan and its detached receipt can legitimately contend for the
        // placement permit. Allow the executor one real scheduled retry while
        // keeping each individual maintenance call within its network budget.
        let first_backoff = crate::transfer::repair_retry_delay_ticks(1);
        let deadline = deadline
            + Duration::from_nanos(crate::transfer::repair_retry_delay_nanos_for_ticks(
                first_backoff,
            ));
        loop {
            let current = control.with_client(|kv| {
                DfsControlPlaneStore::new(kv.as_mut())
                    .placement_reconciliation(&object.file_system_id, job_id)
                    .unwrap()
                    .unwrap()
            });
            assert_eq!(current.job_id, job_id);
            assert!(
                Instant::now() < deadline,
                "adaptive job missed its budget: {current:?}, repair={:?}",
                repair_evidence()
            );
            if current.state == DfsPlacementReconciliationState::Completed {
                assert_eq!(current.pending_repair_count, 0);
                break;
            }
            assert_ne!(
                current.state,
                DfsPlacementReconciliationState::Failed,
                "{current:?}"
            );
            if current.state == DfsPlacementReconciliationState::Repairing {
                // The executor now owns the outstanding copy. Observe its edge
                // before reading the index so a concurrent receipt cannot be
                // missed. Forcing another placement scan here competes with
                // that receipt for the same policy-mutation permit.
                let seen = runtime
                    .repair_executor_progress(&primary)
                    .unwrap_or_default();
                let index = runtime
                    .node_metadata(&primary)
                    .unwrap()
                    .repair_index_objects(&shard_id, &objects)
                    .unwrap();
                if index
                    .needs
                    .iter()
                    .any(|(_, need)| need.owner_intent_id.as_deref() == Some(intent_id))
                {
                    assert!(
                        runtime.wait_for_repair_executor_progress(&primary, seen, deadline),
                        "adaptive repair made no progress: {current:?}, repair={:?}",
                        repair_evidence()
                    );
                    continue;
                }
            }
            for owner in
                std::iter::once(&coordinator).chain((&primary != &coordinator).then_some(&primary))
            {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "adaptive job budget exhausted: {current:?}"
                );
                let tick = runtime
                    .maintenance_tick(
                        owner,
                        remaining.min(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT),
                    )
                    .unwrap();
                assert!(
                    tick.outcome.is_ok(),
                    "adaptive continuation failed on {owner}: {:?}, repair={:?}",
                    tick.outcome,
                    repair_evidence()
                );
            }
        }
    };
    finish_job(
        &prior.job_id,
        &prior_intent_id,
        Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT,
    );
    let mut service = runtime.metadata_primary_service(&object.path).unwrap();
    assert_eq!(service.node_id(), &primary);
    let current = service
        .current_read_object_metadata(&object.object_id)
        .unwrap();
    assert_eq!(current.version, object.version);
    assert_eq!(current.content_hash, object.content_hash);
    let prior_owner = service
        .metadata_backend()
        .unwrap()
        .get_intent(&object.object_id, &prior_intent_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            prior_owner.policy.min_commit_replicas,
            prior_owner.policy.desired_replicas
        ),
        (2, 3)
    );
    assert!(
        service
            .metadata_backend()
            .unwrap()
            .get_intent_receipt(&object.object_id, &prior_intent_id)
            .unwrap()
            .is_none()
    );
    let job = make_job(
        candidates_b,
        "/services/native-policy-preservation",
        DfsPlacementScope::Subtree,
    );
    let (_, policy, placement) = service
        .reconciliation_placement_for_object_with_pins(
            &job.accepted_config,
            &runtime.metadata_shards().unwrap(),
            &job,
            &current,
            &[],
        )
        .unwrap();
    assert_eq!(
        (policy.min_commit_replicas, policy.desired_replicas),
        (2, 3)
    );
    assert_ne!(
        placement.plan.desired_replica_nodes,
        prior_owner.desired_replica_node_ids
    );
    let intent_id = format!(
        "placement:{}:{}:{}",
        job.job_id, object.object_id, object.version
    );
    let interruption = PlacementBirthInterrupt::new(
        intent_id.clone(),
        prior_intent_id.clone(),
        &primary,
        &object,
    );
    drop(service);
    assert!(put_placement_update(&job));
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    while !interruption.reached() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "actual adaptive B publication cut was not reached"
        );
        let tick = runtime.maintenance_tick(&coordinator, remaining).unwrap();
        assert!(
            tick.outcome.is_ok() || interruption.reached(),
            "unexpected native B failure: {:?}",
            tick.outcome
        );
    }
    assert!(
        Instant::now() < deadline,
        "birth observed after the native deadline"
    );
    let cut = interruption.take();
    drop(interruption);
    assert_eq!(cut.object.version, object.version);
    assert_eq!(cut.object.content_hash, object.content_hash);
    assert_eq!(cut.prior, prior_owner);
    assert_eq!(cut.current.intent_id, intent_id);
    assert!(crate::placement::current_placement_repair_owner_matches_identity(&cut.prior));
    assert!(crate::placement::current_placement_repair_owner_matches_identity(&cut.current));
    assert!(
        cut.global_error
            .contains("multiple current placement owners")
    );
    assert_eq!(cut.exact.policy, policy);
    assert_eq!(
        cut.exact.desired_replica_node_ids,
        placement.plan.desired_replica_nodes
    );
    eprintln!(
        "NATIVE_TWO_OWNER_CUT job={} prior={} current={} object={} version={} global_error={}",
        job.job_id,
        cut.prior.intent_id,
        cut.current.intent_id,
        object.object_id,
        object.version,
        cut.global_error
    );
    // The captured rows came from the actual author at PutIntent, before its
    // old-owner retirement. Neither an observation nor this hook grants replay.
    let mut caller = runtime.client(&primary).unwrap();
    let wrong_job = caller.route_namespace_operation(
        primary.clone(),
        DfsNamespaceOperation::ReconcilePlacement {
            job_id: sinomo_core::Id::generate().to_string(),
            path: object.path.clone(),
            object_id: object.object_id.clone(),
            expected_version: object.version.clone(),
            object_policy: object.policy.clone(),
            replication_policy: policy.clone(),
            desired_replica_node_ids: cut.exact.desired_replica_node_ids.clone(),
        },
    );
    assert!(
        wrong_job.is_err(),
        "another job cannot borrow the committed owner"
    );
    drop(caller);
    service = runtime.metadata_primary_service(&object.path).unwrap();
    let mut wrong_config = job.accepted_config.clone();
    upsert_placement_rule(
        &mut wrong_config.subtree_policies,
        normalize_placement_rule(
            &object.path,
            DfsPlacementScope::SelfOnly,
            DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 1).unwrap(),
        )
        .unwrap(),
    );
    assert!(
        !service
            .managed_placement_intent_matches_job(
                &crate::intent::distributed_intent_from_record(&cut.current),
                &cut.object,
                &job,
                &wrong_config,
                &runtime.metadata_shards().unwrap(),
            )
            .unwrap(),
        "an uninstalled conflicting config cannot validate this job payload"
    );
    assert_eq!(
        service
            .metadata_backend()
            .unwrap()
            .get_intent(&object.object_id, &intent_id)
            .unwrap()
            .unwrap(),
        cut.current
    );
    drop(service);
    finish_job(&job.job_id, &intent_id, deadline);
    let mut service = runtime.client(&primary).unwrap();
    let current = service
        .current_read_object_metadata_distributed(&object.object_id)
        .unwrap();
    let store = runtime.node_metadata(&primary).unwrap();
    let backend = &store;
    assert!(
        backend
            .get_intent_receipt(&object.object_id, &prior_intent_id)
            .unwrap()
            .is_some()
    );
    let history = backend
        .object_write_intent_history(&object.object_id)
        .unwrap();
    assert!(
        history
            .intents
            .iter()
            .all(|owner| owner.intent_id != prior_intent_id)
    );
    assert!(history.receipts.iter().any(|receipt| {
        receipt.intent_id == prior_intent_id && receipt.matches_intent(&cut.prior)
    }));
    assert!(
        crate::content_durability::current_placement_durability_for_intent_from_backend(
            backend,
            &current,
            &prior_intent_id,
        )
        .unwrap()
        .is_none(),
        "a reconstructed terminal receipt is not an executable placement owner"
    );
    assert_eq!(
        backend
            .get_intent(&object.object_id, &intent_id)
            .unwrap()
            .unwrap(),
        cut.current
    );
    assert_eq!(
        crate::content_durability::current_content_durability_from_backend(backend, &current)
            .unwrap(),
        Some(cut.exact)
    );
    assert_eq!(
        backend
            .get_version(&object.object_id, &object.version)
            .unwrap()
            .unwrap()
            .content_durability,
        Some(original_durability.clone())
    );
    // A later sibling policy invalidates a subtree-wide mutation, but cannot
    // invalidate the completed owner's exact receipt on this unchanged file.
    runtime
        .apply_placement_policy(
            &primary,
            "/services/native-policy-preservation/other",
            DfsPlacementScope::Subtree,
            DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 1).unwrap(),
        )
        .unwrap();
    drop(service);
    let mut service = runtime.metadata_primary_service(&object.path).unwrap();
    assert!(
        service
            .acquire_authoritative_placement_reconciliation(
                &object.file_system_id,
                &job.job_id,
                Some(&object.path),
            )
            .unwrap()
            .is_none()
    );
    let target = cut
        .current
        .desired_replica_node_ids
        .iter()
        .find(|node| !original_durability.desired_replica_node_ids.contains(node))
        .expect("adaptive target outside the original write quorum");
    assert!(
        service
            .with_table_intent_placement_authority(
                &object.object_id,
                &prior_intent_id,
                &object.version,
                target,
                object.content_hash.as_deref().unwrap(),
                |_, _| Ok(()),
            )
            .unwrap()
            .is_none(),
        "compacted placement must not regain execution authority"
    );
    assert!(
        service
            .with_table_intent_placement_authority(
                &object.object_id,
                &intent_id,
                &object.version,
                target,
                "wrong hash",
                |_, _| Ok(()),
            )
            .unwrap()
            .is_none()
    );
    let previous = service
        .backend_receipt_for_replica(&object.object_id, &object.version, target)
        .unwrap()
        .expect("the completed job published this replica");
    // Recreate the late receipt deficit on the same bytes. Use the actual
    // withdrawal path and wait for the content worker to publish its new proof.
    service
        .mark_remote_read_location_missing(
            &object.object_id,
            &object.version,
            &object.content_hash,
            target,
        )
        .unwrap();
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    loop {
        let seen = runtime
            .repair_executor_progress(&primary)
            .unwrap_or_default();
        if let Some(receipt) = service
            .backend_receipt_for_replica(&object.object_id, &object.version, target)
            .unwrap()
            && receipt.generation > previous.generation
        {
            assert_eq!(receipt.content_hash, previous.content_hash);
            assert_ne!(receipt.receipt.event_id, previous.receipt.event_id);
            break;
        }
        assert!(
            runtime.wait_for_repair_executor_progress(&primary, seen, deadline),
            "completed placement's replica receipt did not settle: {:?}",
            repair_evidence()
        );
    }
    runtime
        .apply_placement_policy(
            &primary,
            &object.path,
            DfsPlacementScope::SelfOnly,
            DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 1).unwrap(),
        )
        .unwrap();
    assert_eq!(
        service
            .with_table_intent_placement_authority(
                &object.object_id,
                &intent_id,
                &object.version,
                target,
                object.content_hash.as_deref().unwrap(),
                |_, _| Ok(true)
            )
            .unwrap(),
        None,
        "a policy change applying to the file must still fence its old receipt",
    );
    drop(service);
    drop(control);
    runtime.close().unwrap();
}

#[test]
fn native_same_service_local_receipt_supersedes_its_negative_read_prune() {
    native_same_service_local_receipt_control(false);
}

#[test]
fn native_local_receipt_preserves_other_and_later_negative_read_evidence() {
    native_same_service_local_receipt_control(true);
}

fn native_same_service_local_receipt_control(check_negatives: bool) {
    let label = if check_negatives {
        "native-local-receipt-negative-read-fences"
    } else {
        "native-same-service-local-receipt-prune"
    };
    let path = "/services/same-service-local-receipt.bin";
    let (runtime, mut writer, assignment) =
        crate::test_support::current_native_metadata_service(label, 3, path).unwrap();
    let primary = assignment.primary_node_id.clone();
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(label, 3);
    let expected = nodes.iter().cloned().collect::<BTreeSet<_>>();
    let minimum = if check_negatives { 1 } else { 2 };
    let old_version = if check_negatives {
        Some(
            writer
                .posix_write_file(
                    path,
                    b"older real bytes for nonmatching read identities",
                    crate::DfsWriteOptions {
                        policy: DfsReplicationPolicy::new(minimum, 3).unwrap(),
                        replica_candidates: nodes.clone(),
                        wait_for_commit: true,
                        foreground_replica_repair: true,
                    },
                )
                .unwrap(),
        )
    } else {
        None
    };
    let written = writer
        .posix_write_file(
            path,
            b"real local bytes survive metadata withdrawal and are verified again",
            crate::DfsWriteOptions {
                policy: DfsReplicationPolicy::new(minimum, 3).unwrap(),
                replica_candidates: nodes,
                wait_for_commit: true,
                foreground_replica_repair: true,
            },
        )
        .unwrap();
    drop(writer);
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    let (intent, old_receipt) = loop {
        let inspect = runtime.metadata_primary_service(path).unwrap();
        let backend = inspect.metadata_backend().unwrap();
        let receipts = backend
            .receipts_for_version(&written.object_id, &written.version)
            .unwrap();
        let matched = receipts
            .iter()
            .filter(|receipt| {
                receipt.receipt.committed_version == written.version
                    && receipt.content_hash == written.content_hash
            })
            .map(|receipt| receipt.replica_node_id.clone())
            .collect::<BTreeSet<_>>();
        if matched == expected {
            let history = backend
                .object_write_intent_history(&written.object_id)
                .unwrap();
            let intent = history
                .intents
                .into_iter()
                .find(|intent| {
                    intent.target_version == written.version
                        && intent.content_hash == written.content_hash
                        && intent.status == crate::DfsWriteIntentStatus::Committed
                        && intent.publication.is_current()
                        && !intent.intent_id.starts_with("placement:")
                })
                .expect("actual current write retains its full repair owner");
            let receipt = receipts
                .into_iter()
                .find(|receipt| receipt.replica_node_id == primary)
                .unwrap();
            drop(inspect);
            break (intent, receipt);
        }
        drop(inspect);
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "normal N3 setup did not settle");
        let tick = runtime.maintenance_tick(&primary, remaining).unwrap();
        assert!(tick.outcome.is_ok(), "normal N3 setup: {:?}", tick.outcome);
    };
    // Select this one real Core producer while preserving its own read state.
    // The existing negative-only hook excludes competing autonomous recovery.
    let pause = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        runtime.data_dir(&primary),
        std::sync::Arc::new(|point, command, _context| {
            if matches!(
                point,
                crate::runtime_host::DaemonDfsPreDispatchTestPoint::BeforeResidentPreflight
            ) && command.is_none()
            {
                return Err(DfsError::Cancelled {
                    operation: "isolated same-service local receipt control",
                });
            }
            Ok(())
        }),
    );
    let mut service = runtime.metadata_primary_service(path).unwrap();
    let admission = service
        .acquire_prepared_execution(&crate::DfsPreparedOperationScope {
            file_system_id: assignment.file_system_id,
            shard_id: crate::DfsMetadataShardId::new(assignment.shard_id),
            owner_epoch: assignment.epoch,
            operation_id: format!("native-same-service-local-receipt:{}", written.object_id),
        })
        .unwrap()
        .expect("the actual owner grants ExactShard admission");
    let hash = written.content_hash.as_deref().unwrap();
    let other_node = expected
        .iter()
        .find(|node| **node != primary)
        .unwrap()
        .clone();
    if let Some(old) = old_version.as_ref() {
        assert_eq!(old.object_id, written.object_id);
        assert_ne!(old.version, written.version);
        assert_ne!(old.content_hash, written.content_hash);
        // The W1 negative variant leaves a real third holder while withdrawing
        // two locations. Nonmatching request identities never alter metadata.
        service
            .mark_remote_read_location_missing(
                &written.object_id,
                &written.version,
                &written.content_hash,
                &other_node,
            )
            .unwrap();
        service
            .mark_remote_read_location_missing(
                &written.object_id,
                &old.version,
                &written.content_hash,
                &primary,
            )
            .unwrap();
        service
            .mark_remote_read_location_missing(
                &written.object_id,
                &written.version,
                &old.content_hash,
                &primary,
            )
            .unwrap();
    }
    service
        .mark_remote_read_location_missing(
            &written.object_id,
            &written.version,
            &written.content_hash,
            &primary,
        )
        .unwrap();
    assert!(
        service
            .backend_receipt_for_replica(&written.object_id, &written.version, &primary)
            .unwrap()
            .is_none()
    );
    assert!(
        !service
            .current_read_object_metadata(&written.object_id)
            .unwrap()
            .current_locations
            .contains(&primary)
    );
    // Rebuild only from actual durable rows. Hydration preserves the reader's
    // negative cache and must not invent a replacement intent or receipt.
    service.hydrate_from_metadata_backend().unwrap();
    assert!(
        service
            .coordinator
            .receipts_for_intent(&intent.intent_id)
            .iter()
            .all(|receipt| receipt.replica_node_id != primary)
    );
    assert!(
        !service
            .current_read_object_metadata(&written.object_id)
            .unwrap()
            .current_locations
            .contains(&primary)
    );
    service
        .record_local_pending_write_receipt_if_desired(
            &intent.intent_id,
            &written.object_id,
            &written.version,
            hash,
        )
        .unwrap();
    let fresh = service
        .backend_receipt_for_replica(&written.object_id, &written.version, &primary)
        .unwrap()
        .expect("fresh local verification published its actual receipt");
    assert_ne!(fresh.receipt.event_id, old_receipt.receipt.event_id);
    let raw = service
        .metadata_backend()
        .unwrap()
        .get_object(&written.object_id)
        .unwrap()
        .unwrap();
    assert!(raw.current_locations.contains(&primary));
    let filtered = service
        .current_read_object_metadata(&written.object_id)
        .unwrap();
    let pruned = service
        .reads
        .transient_remote_read_pruned_locations
        .get(&(
            written.object_id.clone(),
            written.version.clone(),
            written.content_hash.clone(),
        ))
        .cloned()
        .unwrap_or_default();
    eprintln!(
        "NATIVE_SAME_SERVICE_LOCAL_RECEIPT {}",
        serde_json::json!({
            "intent_id": intent.intent_id, "object_id": written.object_id,
            "version": written.version, "content_hash": written.content_hash,
            "node_id": primary, "old_receipt": old_receipt, "fresh_receipt": fresh,
            "raw_locations": raw.current_locations, "filtered_locations": filtered.current_locations,
            "exact_prune_set": pruned,
        })
    );
    if let Some(old) = old_version.as_ref() {
        assert!(filtered.current_locations.contains(&primary));
        assert!(!filtered.current_locations.contains(&other_node));
        // Project requested reads through the real consumer. These deliberately
        // nonmatching identities are DATA only, never installed as metadata.
        for (version, hash) in [
            (old.version.clone(), written.content_hash.clone()),
            (written.version.clone(), old.content_hash.clone()),
        ] {
            let mut requested = raw.clone();
            requested.version = version;
            requested.content_hash = hash;
            requested.current_locations = vec![primary.clone()];
            service.apply_transient_remote_read_location_prunes(&mut requested);
            assert!(requested.current_locations.is_empty());
        }
        // A generic historical claim is not a fresh local verification. It
        // cannot unmask the other target, even when receipt replay deduplicates.
        service
            .put_metadata_receipt(
                &written.file_system_id,
                &written.object_id,
                &written.version,
                &other_node,
                written.content_hash.as_deref().unwrap(),
                service
                    .backend_receipt_slot_generation(
                        &written.object_id,
                        &written.version,
                        &other_node,
                    )
                    .unwrap(),
            )
            .unwrap();
        assert!(
            !service
                .put_metadata_receipt(
                    &written.file_system_id,
                    &written.object_id,
                    &written.version,
                    &other_node,
                    written.content_hash.as_deref().unwrap(),
                    service
                        .backend_receipt_slot_generation(
                            &written.object_id,
                            &written.version,
                            &other_node
                        )
                        .unwrap(),
                )
                .unwrap()
        );
        assert!(
            !service
                .current_read_object_metadata(&written.object_id)
                .unwrap()
                .current_locations
                .contains(&other_node)
        );
        service
            .mark_remote_read_location_missing(
                &written.object_id,
                &written.version,
                &written.content_hash,
                &primary,
            )
            .unwrap();
        assert!(
            service
                .coordinator
                .receipts_for_intent(&intent.intent_id)
                .iter()
                .any(|receipt| receipt.replica_node_id == primary)
        );
        // The deduplicated producer branch does not establish a new receipt.
        service
            .record_local_pending_write_receipt_if_desired(
                &intent.intent_id,
                &written.object_id,
                &written.version,
                written.content_hash.as_deref().unwrap(),
            )
            .unwrap();
        assert!(
            !service
                .current_read_object_metadata(&written.object_id)
                .unwrap()
                .current_locations
                .contains(&primary)
        );
        service
            .put_metadata_receipt(
                &written.file_system_id,
                &written.object_id,
                &written.version,
                &primary,
                written.content_hash.as_deref().unwrap(),
                service
                    .backend_receipt_slot_generation(&written.object_id, &written.version, &primary)
                    .unwrap(),
            )
            .unwrap();
        assert!(
            !service
                .put_metadata_receipt(
                    &written.file_system_id,
                    &written.object_id,
                    &written.version,
                    &primary,
                    written.content_hash.as_deref().unwrap(),
                    service
                        .backend_receipt_slot_generation(
                            &written.object_id,
                            &written.version,
                            &primary
                        )
                        .unwrap(),
                )
                .unwrap()
        );
        let later = service
            .current_read_object_metadata(&written.object_id)
            .unwrap();
        assert!(!later.current_locations.contains(&primary));
        assert!(!later.current_locations.contains(&other_node));
    }
    drop(admission);
    drop(service);
    drop(pause);
    assert!(
        filtered.current_locations.contains(&primary),
        "fresh admitted local verification/publication must supersede the same reader's negative"
    );
    runtime.close().unwrap();
}

/// A native cluster whose services shard is led by another node than the
/// filesystem owner. The root primary, which coordinates placement jobs, is
/// one of the shard's members: it reads a written version's W/N from its own
/// copy. Returns the filesystem configuration, the job coordinator, the
/// services assignment and the complete content roster.
fn native_services_shard_led_by_another_node_than_the_owner(
    label: &str,
    node_count: usize,
) -> (
    crate::test_support::DfsTestRuntime,
    DfsFileSystemConfig,
    NodeId,
    crate::DfsMetadataShardConfig,
    Vec<DfsNodeAdvertisement>,
) {
    let (runtime, mut initial, assigned) =
        crate::test_support::current_native_metadata_service(label, node_count, "/services")
            .unwrap();
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(label, node_count);
    let config = initial.current_placement_file_system_config().unwrap();
    drop(initial);
    let coordinator = runtime.root_shard().unwrap().primary_node_id;
    let members = std::iter::once(assigned.primary_node_id.clone())
        .chain(assigned.replica_node_ids.iter().cloned())
        .collect::<BTreeSet<_>>();
    let primary = if assigned.primary_node_id != config.owner_node_id {
        assigned.primary_node_id.clone()
    } else {
        members
            .iter()
            .chain(&nodes)
            .find(|node| **node != config.owner_node_id)
            .unwrap()
            .clone()
    };
    let services = runtime
        .reassign_metadata_shard(
            &assigned.file_system_id,
            &assigned.shard_id,
            primary.clone(),
            members
                .into_iter()
                .chain([coordinator.clone()])
                .filter(|node| *node != primary)
                .collect(),
        )
        .unwrap();
    assert_eq!(services.primary_node_id, primary);
    assert_ne!(
        primary, config.owner_node_id,
        "the shard is led by another node than the filesystem owner"
    );
    let mut observer = runtime.client(&primary).unwrap();
    let expected_nodes = nodes.into_iter().collect::<BTreeSet<_>>();
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    let candidates = loop {
        let candidates = observer.placement_content_candidates().unwrap();
        if candidates
            .iter()
            .map(|candidate| candidate.node_id.clone())
            .collect::<BTreeSet<_>>()
            == expected_nodes
        {
            break candidates;
        }
        assert!(
            Instant::now() < deadline,
            "actual native content roster incomplete"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    drop(observer);
    (runtime, config, coordinator, services, candidates)
}

/// A file's writes are planned at the primary of its metadata shard. On a
/// shard led by another node than the filesystem owner, a reconciliation job
/// must plan from that same primary: it then keeps freshly written files
/// where their writes placed them, and its coordinator computes the plan the
/// receiving primary validates.
#[test]
fn native_reconciliation_plans_freshly_written_files_from_their_shard_primary() {
    const NODES: usize = 4;
    let label = "native-placement-shard-primary-coordinator";
    let directory = "/services/native-shard-primary-coordinator";
    let (runtime, config, coordinator, services, candidates) =
        native_services_shard_led_by_another_node_than_the_owner(label, NODES);
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(label, NODES);
    let owner = config.owner_node_id.clone();
    let primary = services.primary_node_id.clone();
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;

    let mut writer = runtime.client(&primary).unwrap();
    writer.posix_mkdir_all(directory).unwrap();
    // One copy can only be placed at the node that plans it; three of four
    // leave the planner a choice among the others.
    let written = [("one-copy.bin", 1, 1), ("a.bin", 2, 3), ("b.bin", 2, 3)]
        .into_iter()
        .map(|(name, minimum, desired)| {
            writer
                .posix_write_file(
                    &format!("{directory}/{name}"),
                    format!("freshly written {name} stays where its write placed it").as_bytes(),
                    crate::DfsWriteOptions {
                        policy: DfsReplicationPolicy::new(minimum, desired).unwrap(),
                        replica_candidates: nodes.clone(),
                        wait_for_commit: true,
                        foreground_replica_repair: true,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    drop(writer);
    // Each write's own plan, once every planned copy is a current location.
    let placed = |object: &DfsObjectMetadata| {
        runtime
            .node_metadata(&primary)
            .unwrap()
            .get_version(&object.object_id, &object.version)
            .unwrap()
            .unwrap()
            .content_durability
            .unwrap()
            .desired_replica_node_ids
            .into_iter()
            .collect::<BTreeSet<_>>()
    };
    let current = |stat: &DfsStat| {
        runtime
            .node_metadata(&primary)
            .unwrap()
            .get_object(&stat.object_id)
            .unwrap()
            .unwrap()
    };
    let objects = loop {
        let objects = written.iter().map(&current).collect::<Vec<_>>();
        if objects.iter().all(|object| {
            object
                .current_locations
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                == placed(object)
        }) {
            break objects;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "written copies did not settle");
        let tick = runtime.maintenance_tick(&primary, remaining).unwrap();
        assert!(tick.outcome.is_ok(), "write settle: {:?}", tick.outcome);
    };
    for (object, stat) in objects.iter().zip(&written) {
        assert_eq!(object.version, stat.version);
        assert!(
            placed(object).contains(&primary),
            "a write is planned from its shard's primary"
        );
    }
    assert_eq!(placed(&objects[0]), BTreeSet::from([primary.clone()]));

    let observer = runtime.client(&coordinator).unwrap();
    let snapshot = loop {
        if let Some(snapshot) = observer.placement_snapshot_cache.snapshot()
            && snapshot.primary_node_id == coordinator
            && !snapshot.nodes.is_empty()
            && time::OffsetDateTime::now_utc() <= snapshot.expires_at
        {
            break (*snapshot).clone();
        }
        assert!(
            Instant::now() < deadline,
            "actual native root placement observation was unavailable"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    drop(observer);
    let job = crate::control_plane::build_adaptive_placement_reconciliation_job(
        sinomo_core::Id::generate().to_string(),
        &config,
        directory.to_string(),
        DfsPlacementScope::Subtree,
        BTreeSet::new(),
        candidates,
        snapshot,
        crate::DfsAdaptivePlacementBudget::default(),
        0,
        dfs_now_unix_nanos(),
    )
    .unwrap();

    // The job coordinator plans each object from its page's proven shards.
    let planned = runtime
        .with_main_maintenance_service(&coordinator, |service| {
            let page = service
                .prepare_placement_page_authority(&config)
                .unwrap()
                .unwrap();
            objects
                .iter()
                .map(|object| {
                    let (_, replication, placement) = service
                        .reconciliation_placement_for_object_with_pins(
                            &job.accepted_config,
                            &page.shards,
                            &job,
                            object,
                            &[],
                        )
                        .unwrap();
                    (replication, placement.plan.desired_replica_nodes)
                })
                .collect::<Vec<_>>()
        })
        .unwrap();
    let receiver = runtime.metadata_primary_service(directory).unwrap();
    assert_eq!(receiver.node_id(), &primary);
    for (object, (replication, desired)) in objects.iter().zip(&planned) {
        assert_eq!(
            desired.iter().cloned().collect::<BTreeSet<_>>(),
            placed(object),
            "reconciliation must not relocate {}",
            object.path
        );
        // The receiving primary validates a payload against its own plan,
        // ranked from the shard it was admitted on.
        let (_, validated, validation) = receiver
            .reconciliation_placement_for_object_with_pins(
                &job.accepted_config,
                std::slice::from_ref(&services),
                &job,
                object,
                &[],
            )
            .unwrap();
        assert_eq!(
            (&validated, &validation.plan.desired_replica_nodes),
            (replication, desired),
            "the job coordinator and the receiving primary plan {} alike",
            object.path
        );
    }
    // Ranked from the filesystem owner instead, the one-copy file would move.
    let (_, _, from_owner) = receiver
        .reconciliation_placement_for_object_with_pins(
            &job.accepted_config,
            &[],
            &job,
            &objects[0],
            &[],
        )
        .unwrap();
    drop(receiver);
    assert_eq!(from_owner.plan.desired_replica_nodes, vec![owner.clone()]);
    assert_eq!(planned[0].1, vec![primary.clone()]);

    // The served job reaches the same result: nothing to update or repair.
    let control = runtime.shared_control_plane().unwrap();
    assert!(control.with_client(|kv| {
        DfsControlPlaneStore::new(kv.as_mut())
            .compare_and_put_placement_update(&config, &config, &job)
            .unwrap()
            .is_some()
    }));
    let deadline = Instant::now() + sinomo_core::network::DEFAULT_NETWORK_TIMEOUT;
    let completed = loop {
        let current = control.with_client(|kv| {
            DfsControlPlaneStore::new(kv.as_mut())
                .placement_reconciliation(&config.file_system_id, &job.job_id)
                .unwrap()
                .unwrap()
        });
        if current.state == DfsPlacementReconciliationState::Completed {
            break current;
        }
        assert_ne!(
            current.state,
            DfsPlacementReconciliationState::Failed,
            "{current:?}"
        );
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "job missed its budget: {current:?}");
        let tick = runtime.maintenance_tick(&coordinator, remaining).unwrap();
        assert!(tick.outcome.is_ok(), "job page: {:?}", tick.outcome);
    };
    assert!(completed.last_error.is_none(), "{completed:?}");
    assert_eq!(
        completed.matched_object_count,
        objects.len() + 1,
        "the directory and its files: {completed:?}"
    );
    assert_eq!(
        (
            completed.updated_object_count,
            completed.scheduled_repair_count
        ),
        (0, 0),
        "reconciliation relocated freshly written files: {completed:?}"
    );
    assert_eq!(written.iter().map(&current).collect::<Vec<_>>(), objects);

    // The receiving primary accepts the coordinator's payload and rejects
    // one ranked from the filesystem owner.
    let mut caller = runtime.client(&coordinator).unwrap();
    caller.refresh_control_plane_latest().unwrap();
    let mut reconcile = |desired: &[NodeId]| {
        caller.route_namespace_operation(
            primary.clone(),
            DfsNamespaceOperation::ReconcilePlacement {
                job_id: job.job_id.clone(),
                path: objects[0].path.clone(),
                object_id: objects[0].object_id.clone(),
                expected_version: objects[0].version.clone(),
                object_policy: objects[0].policy.clone(),
                replication_policy: planned[0].0.clone(),
                desired_replica_node_ids: desired.to_vec(),
            },
        )
    };
    reconcile(&planned[0].1).unwrap();
    let rejected = reconcile(&from_owner.plan.desired_replica_nodes).unwrap_err();
    assert!(
        rejected
            .to_string()
            .contains("no longer matches authoritative job"),
        "{rejected}"
    );
    drop(caller);
    drop(control);
    assert_eq!(written.iter().map(&current).collect::<Vec<_>>(), objects);
    runtime.close().unwrap();
}

/// A placement a job committed keeps the coordinator recorded with it, the
/// primary that committed it. After the shard's primary changes, the new
/// primary replays the plan that primary ranked, not one ranked from itself.
#[test]
fn native_placement_replay_after_handoff_plans_from_the_committing_primary() {
    const NODES: usize = 4;
    let label = "native-placement-replay-coordinator";
    let path = "/services/native-replay-coordinator.bin";
    let (runtime, _, coordinator, services, _) =
        native_services_shard_led_by_another_node_than_the_owner(label, NODES);
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(label, NODES);
    let primary = services.primary_node_id.clone();
    let mut writer = runtime.client(&primary).unwrap();
    let stat = writer
        .posix_write_file(
            path,
            b"one copy at the primary that planned it",
            crate::DfsWriteOptions {
                policy: DfsReplicationPolicy::new(1, 1).unwrap(),
                replica_candidates: nodes,
                wait_for_commit: true,
                foreground_replica_repair: true,
            },
        )
        .unwrap();
    drop(writer);
    // A second copy leaves the planner a choice its coordinator decides.
    let job = runtime
        .apply_placement_policy(
            &primary,
            path,
            DfsPlacementScope::SelfOnly,
            DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 2).unwrap(),
        )
        .unwrap();
    let intent_id = format!(
        "placement:{}:{}:{}",
        job.job_id, stat.object_id, stat.version
    );
    let committer = runtime.metadata_primary_service(path).unwrap();
    assert_eq!(committer.node_id(), &primary);
    let object = committer
        .current_read_object_metadata(&stat.object_id)
        .unwrap();
    assert_eq!(object.version, stat.version);
    let (resolved, replication, placement) = committer
        .reconciliation_placement_for_object_with_pins(
            &job.accepted_config,
            std::slice::from_ref(&services),
            &job,
            &object,
            &[],
        )
        .unwrap();
    drop(committer);
    let desired = placement.plan.desired_replica_nodes;
    assert_eq!(desired.len(), 2);
    assert_eq!(desired[0], primary, "the committing primary ranks first");
    let operation = DfsNamespaceOperation::ReconcilePlacement {
        job_id: job.job_id.clone(),
        path: object.path.clone(),
        object_id: object.object_id.clone(),
        expected_version: object.version.clone(),
        object_policy: resolved.policy.consistency,
        replication_policy: replication,
        desired_replica_node_ids: desired.clone(),
    };
    let mut caller = runtime.client(&coordinator).unwrap();
    caller.refresh_control_plane_latest().unwrap();
    caller
        .route_namespace_operation(primary.clone(), operation.clone())
        .unwrap();
    let recorded = runtime
        .node_metadata(&primary)
        .unwrap()
        .get_intent(&object.object_id, &intent_id)
        .unwrap()
        .expect("the primary committed this job's placement");
    assert_eq!(recorded.status, crate::DfsWriteIntentStatus::Committed);
    assert_eq!(recorded.coordinator_node_id, primary);
    assert_eq!(recorded.desired_replica_node_ids, desired);

    let members = std::iter::once(&services.primary_node_id)
        .chain(&services.replica_node_ids)
        .cloned()
        .collect::<BTreeSet<_>>();
    let successor = members
        .iter()
        .find(|node| **node != primary && **node != coordinator)
        .or_else(|| members.iter().find(|node| **node != primary))
        .unwrap()
        .clone();
    let moved = runtime
        .reassign_metadata_shard(
            &services.file_system_id,
            &services.shard_id,
            successor.clone(),
            members
                .into_iter()
                .filter(|node| *node != successor)
                .collect(),
        )
        .unwrap();
    assert_eq!(moved.primary_node_id, successor);
    assert_ne!(successor, primary);

    // The ordinary route lets the serving new primary own admission.
    caller.refresh_control_plane_latest().unwrap();
    caller
        .route_namespace_operation(successor.clone(), operation)
        .expect("the new primary replays the placement its predecessor committed");
    drop(caller);
    let replayer = runtime.metadata_primary_service(path).unwrap();
    assert_eq!(replayer.node_id(), &successor);
    assert_eq!(
        replayer
            .metadata_backend()
            .unwrap()
            .get_intent(&object.object_id, &intent_id)
            .unwrap(),
        Some(recorded)
    );
    let current = replayer
        .current_read_object_metadata(&object.object_id)
        .unwrap();
    assert_eq!(current.version, object.version);
    let (_, _, replayed) = replayer
        .reconciliation_placement_for_object_with_pins(
            &job.accepted_config,
            std::slice::from_ref(&moved),
            &job,
            &current,
            &[],
        )
        .unwrap();
    drop(replayer);
    assert_eq!(
        replayed.plan.desired_replica_nodes, desired,
        "the new primary recomputes the committed obligation"
    );
    runtime.close().unwrap();
}

/// A maintenance placement page whose object's primary finds the placement
/// permit held ends with no error recorded and no failed-tick rerun; the
/// publication that shows the permit released runs the next page, which
/// completes the job.
#[test]
fn native_placement_page_meeting_a_held_permit_records_no_error_and_resumes_on_its_release() {
    let name = "native-placement-page-permit-held";
    let (runtime, initial, shard) =
        crate::test_support::current_native_metadata_service(name, 2, "/services").unwrap();
    drop(initial);
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(name, 2);
    // The nodes' own maintenance waits while this test sets the job up.
    let held = nodes
        .iter()
        .map(|node| crate::maintenance::phase_runs::hold_full_ticks(&runtime.data_dir(node).root()))
        .collect::<Vec<_>>();
    let coordinator = crate::select_metadata_shard_config_for_path(
        &crate::sifs_file_system_id(),
        &runtime.metadata_shards().unwrap(),
        "/",
    )
    .unwrap()
    .unwrap()
    .primary_node_id;
    let primary = shard.primary_node_id.clone();
    let requester = nodes.iter().find(|node| **node != primary).unwrap().clone();
    let path = format!("/services/{name}.bin");
    let mut confirmed =
        DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedConfirmed, 2, 2).unwrap();
    confirmed.required_node_ids = vec![requester.clone(), primary.clone()];
    let first = runtime
        .apply_placement_policy(&primary, &path, DfsPlacementScope::Subtree, confirmed)
        .unwrap();
    let mut writer = runtime.client(&requester).unwrap();
    writer
        .posix_write_file(
            &path,
            b"held by both nodes",
            crate::DfsWriteOptions {
                policy: DfsReplicationPolicy::new(2, 2).unwrap(),
                replica_candidates: vec![requester.clone(), primary.clone()],
                wait_for_commit: true,
                foreground_replica_repair: true,
            },
        )
        .unwrap();
    drop(writer);
    let control = runtime.shared_control_plane().unwrap();
    let read = |job_id: &str| {
        control
            .with_client(|kv| {
                DfsControlPlaneStore::new(kv.as_mut())
                    .placement_reconciliation(&crate::sifs_file_system_id(), job_id)
            })
            .unwrap()
            .unwrap()
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    // The first policy's job finishes first, so the held page below is the
    // second job's.
    while !matches!(
        read(&first.job_id).state,
        DfsPlacementReconciliationState::Completed | DfsPlacementReconciliationState::Failed
    ) {
        assert!(Instant::now() < deadline, "the first policy's job finishes");
        let tick = runtime
            .maintenance_tick(&coordinator, sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
            .unwrap();
        assert!(tick.outcome.is_ok(), "{:?}", tick.outcome);
    }
    let mut eventual = DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 2).unwrap();
    eventual.required_node_ids = vec![requester.clone(), primary.clone()];
    let job = runtime
        .apply_placement_policy(&primary, &path, DfsPlacementScope::Subtree, eventual)
        .unwrap();
    let read_job = || read(&job.job_id);
    // Another holder takes the job's permit before any page of the job runs.
    let mut holder = runtime.client(&coordinator).unwrap();
    let (_, _, mut permit) = holder
        .acquire_authoritative_placement_reconciliation(
            &job.file_system_id,
            &job.job_id,
            Some(&path),
        )
        .unwrap()
        .unwrap();
    // The coordinator's own maintenance runs the job's page, which its
    // object's primary answers with the held permit.
    let coordinator_root = runtime.data_dir(&coordinator).root();
    let held_pages = || {
        crate::maintenance::phase_runs::count(
            &coordinator_root,
            crate::maintenance::phase_runs::PLACEMENT_PAGE_PERMIT_HELD,
        )
    };
    let launched = |phase| crate::maintenance::phase_runs::count(&coordinator_root, phase);
    let held_before = held_pages();
    drop(held);
    // The passes this setup woke run the page, which meets the held permit.
    // Each change of the job's record, such as the page's scanning
    // checkpoint, asks the coordinator for a probe. Hold the coordinator's
    // ticks once its publication shows the job's last change and every
    // turn it launched has returned: a launch after that is one the release
    // asks for.
    let job_key =
        crate::control_plane::placement_reconciliation_key(&job.file_system_id, &job.job_id);
    let coordinator_publication = runtime.authority_publication(&coordinator).unwrap();
    let settled = || {
        let job_revision = control
            .with_client(|kv| kv.get(&job_key))
            .unwrap()
            .map(|entry| entry.modify_revision);
        held_pages() > held_before
            && coordinator_publication.borrow().revision() >= job_revision
            && crate::maintenance::phase_runs::launches(&coordinator_root).len() as u64
                == launched(crate::maintenance::phase_runs::LAUNCH_RETURN)
    };
    // A launch counted before the release must have returned: a tick held
    // here would keep the loop from launching the one the release asks for.
    let (held, launches_before) = loop {
        assert!(
            Instant::now() < deadline,
            "a page meets the held permit: {:?}",
            read_job()
        );
        if settled() {
            let held = crate::maintenance::phase_runs::hold_full_ticks(&coordinator_root);
            let launches_before = launched(crate::maintenance::phase_runs::FULL_TICK_LAUNCH);
            if settled() {
                break (held, launches_before);
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let waiting = read_job();
    assert_eq!(waiting.last_error, None, "{waiting:?}");
    assert_ne!(
        waiting.state,
        DfsPlacementReconciliationState::Completed,
        "the held page changed nothing: {waiting:?}"
    );
    holder
        .release_placement_authority_permit(&mut permit)
        .unwrap();
    let launch_deadline = Instant::now() + Duration::from_secs(30);
    while launched(crate::maintenance::phase_runs::FULL_TICK_LAUNCH) == launches_before {
        assert!(
            Instant::now() < launch_deadline,
            "the release's publication asks for a tick: {:?}",
            read_job()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(held);
    loop {
        let current = read_job();
        assert_eq!(current.last_error, None, "{current:?}");
        if current.state == DfsPlacementReconciliationState::Completed {
            break;
        }
        assert_ne!(
            current.state,
            DfsPlacementReconciliationState::Failed,
            "{current:?}"
        );
        assert!(
            Instant::now() < deadline,
            "the page the release woke completes the job: {current:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(holder);
}

/// A maintenance placement page plans under the configuration generation its
/// tick was admitted under. A publication that supersedes that generation
/// before the page plans ends the page with no error recorded, and the next
/// page, which that publication wakes, completes the job.
#[test]
fn native_placement_page_superseded_before_planning_records_no_error() {
    let name = "native-placement-page-superseded";
    let (runtime, initial, shard) =
        crate::test_support::current_native_metadata_service(name, 2, "/services").unwrap();
    drop(initial);
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(name, 2);
    // The nodes' own maintenance waits; this test's ticks run the job's pages.
    let held = nodes
        .iter()
        .map(|node| crate::maintenance::phase_runs::hold_full_ticks(&runtime.data_dir(node).root()))
        .collect::<Vec<_>>();
    let coordinator = crate::select_metadata_shard_config_for_path(
        &crate::sifs_file_system_id(),
        &runtime.metadata_shards().unwrap(),
        "/",
    )
    .unwrap()
    .unwrap()
    .primary_node_id;
    let primary = shard.primary_node_id.clone();
    let requester = nodes.iter().find(|node| **node != primary).unwrap().clone();
    let path = format!("/services/{name}.bin");
    let mut confirmed =
        DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedConfirmed, 2, 2).unwrap();
    confirmed.required_node_ids = vec![requester.clone(), primary.clone()];
    let first = runtime
        .apply_placement_policy(&primary, &path, DfsPlacementScope::Subtree, confirmed)
        .unwrap();
    let mut writer = runtime.client(&requester).unwrap();
    writer
        .posix_write_file(
            &path,
            b"held by both nodes",
            crate::DfsWriteOptions {
                policy: DfsReplicationPolicy::new(2, 2).unwrap(),
                replica_candidates: vec![requester.clone(), primary.clone()],
                wait_for_commit: true,
                foreground_replica_repair: true,
            },
        )
        .unwrap();
    drop(writer);
    let control = runtime.shared_control_plane().unwrap();
    let read = |job_id: &str| {
        control
            .with_client(|kv| {
                DfsControlPlaneStore::new(kv.as_mut())
                    .placement_reconciliation(&crate::sifs_file_system_id(), job_id)
            })
            .unwrap()
            .unwrap()
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    // The first policy's job finishes first, so the paused page below is the
    // second job's.
    while !matches!(
        read(&first.job_id).state,
        DfsPlacementReconciliationState::Completed | DfsPlacementReconciliationState::Failed
    ) {
        assert!(Instant::now() < deadline, "the first policy's job finishes");
        let tick = runtime
            .maintenance_tick(&coordinator, sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
            .unwrap();
        assert!(tick.outcome.is_ok(), "{:?}", tick.outcome);
    }
    let mut eventual = DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 2).unwrap();
    eventual.required_node_ids = vec![requester.clone(), primary.clone()];
    let job = runtime
        .apply_placement_policy(&primary, &path, DfsPlacementScope::Subtree, eventual)
        .unwrap();
    let read_job = || read(&job.job_id);
    let (reached, proceed) = crate::placement::pause_next_maintenance_placement_page(
        &runtime.data_dir(&coordinator).root(),
    );
    let pause_reached = std::sync::atomic::AtomicBool::new(false);
    // An unrelated Apply publishes a new configuration generation after the
    // tick admitted the page and before the page reads its job. It is
    // prepared here, as the fixture's Apply prepares one, and committed from
    // the thread that handles the pause.
    let unrelated = {
        let mut policy =
            DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 1, 2).unwrap();
        policy.required_node_ids = vec![requester.clone(), primary.clone()];
        let rule = crate::normalize_placement_rule(
            &format!("/services/{name}-unrelated.bin"),
            DfsPlacementScope::SelfOnly,
            policy,
        )
        .unwrap();
        let expected = control
            .with_client(|kv| {
                DfsControlPlaneStore::new(kv.as_mut())
                    .get_file_system_config(&crate::sifs_file_system_id())
            })
            .unwrap()
            .unwrap();
        let mut planner = runtime.client(&primary).unwrap();
        let candidates = planner.placement_content_candidates().unwrap();
        let snapshot = planner
            .placement_snapshot_cache
            .snapshot()
            .map(|snapshot| (*snapshot).clone());
        drop(planner);
        let mut desired = expected.clone();
        crate::upsert_placement_rule(&mut desired.subtree_policies, rule.clone());
        let job = crate::control_plane::build_placement_reconciliation_job(
            sinomo_core::Id::generate().to_string(),
            &desired,
            rule.path_prefix,
            DfsPlacementScope::SelfOnly,
            BTreeSet::new(),
            candidates,
            snapshot,
            dfs_now_unix_nanos(),
        )
        .unwrap();
        (expected, desired, job)
    };
    let mut publisher = runtime.configuration_publisher(&primary);
    std::thread::scope(|scope| {
        let pause_reached = &pause_reached;
        let proceed = &proceed;
        let publication = scope.spawn(move || {
            let (authority, admitted) = reached
                .recv_timeout(Duration::from_secs(60))
                .expect("a maintenance placement page is admitted");
            pause_reached.store(true, std::sync::atomic::Ordering::SeqCst);
            let (expected, desired, job) = unrelated;
            assert!(
                DfsControlPlaneStore::new(publisher.as_mut())
                    .compare_and_put_placement_update(&expected, &desired, &job)
                    .unwrap()
                    .is_some()
            );
            while authority.generation() == admitted {
                assert!(
                    Instant::now() < deadline,
                    "the coordinator's authority publishes the Apply"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            proceed.notify_one();
        });
        // A tick admits a placement page once the coordinator's tables are
        // resident; the paused page ends its tick.
        loop {
            let tick = runtime
                .maintenance_tick(&coordinator, sinomo_core::network::DEFAULT_NETWORK_TIMEOUT)
                .unwrap();
            assert!(tick.outcome.is_ok(), "{:?}", tick.outcome);
            if pause_reached.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            assert!(Instant::now() < deadline, "a placement page is admitted");
        }
        publication.join().unwrap();
    });
    let superseded = read_job();
    assert_eq!(superseded.last_error, None, "{superseded:?}");
    assert_ne!(
        superseded.state,
        DfsPlacementReconciliationState::Completed,
        "the superseded page planned nothing: {superseded:?}"
    );
    // The nodes' own maintenance runs the pages the publications woke.
    drop(held);
    loop {
        let current = read_job();
        assert_eq!(current.last_error, None, "{current:?}");
        if current.state == DfsPlacementReconciliationState::Completed {
            break;
        }
        assert_ne!(
            current.state,
            DfsPlacementReconciliationState::Failed,
            "{current:?}"
        );
        assert!(
            Instant::now() < deadline,
            "the woken page completes the job: {current:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Where the executor's repair of a withdrawn receipt meets a held placement
/// permit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HeldPermitMeets {
    /// The primary's own receipt: the repair's dispatch publishes it.
    Dispatch,
    /// Another replica's receipt: the repair's reply publishes it.
    Reply,
}

/// A daemon-served file sync whose write's placement permit another holder
/// has waits for the repair executor, not for the permit. A placement job
/// raised the file's desired replicas, so its placement intent is the only
/// owner the sync certifies against, and a file sync needs every desired
/// replica's receipt. The executor's repair of the primary's withdrawn
/// receipt meets the held permit at its dispatch, waits and runs again on
/// its release; the sync then certifies, and nothing records an error.
#[test]
fn native_served_file_sync_waits_for_the_executor_behind_a_held_permit() {
    served_file_sync_waits_for_the_executor_behind_a_held_permit(
        "native-served-sync-held-permit",
        HeldPermitMeets::Dispatch,
    );
}

/// The same, where the repair of another replica's withdrawn receipt meets
/// the held permit on its reply.
#[test]
fn native_served_file_sync_waits_for_a_repair_reply_behind_a_held_permit() {
    served_file_sync_waits_for_the_executor_behind_a_held_permit(
        "native-served-sync-held-permit-reply",
        HeldPermitMeets::Reply,
    );
}

fn served_file_sync_waits_for_the_executor_behind_a_held_permit(
    label: &str,
    meets: HeldPermitMeets,
) {
    use crate::runtime_host::DaemonDfsPreDispatchTestPoint as Point;
    let (runtime, mut service, object, _) = native_current_policy_fixture_with_nodes(label, 4);
    let primary = service.node_id().clone();
    let coordinator = service
        .current_placement_file_system_config()
        .unwrap()
        .owner_node_id;
    let written = service
        .metadata_backend()
        .unwrap()
        .get_version(&object.object_id, &object.version)
        .unwrap()
        .unwrap()
        .content_durability
        .unwrap();
    drop(service);
    let desired_replicas = 4;
    assert!(written.policy.desired_replicas < desired_replicas);
    let job = runtime
        .apply_placement_policy(
            &primary,
            &object.path,
            DfsPlacementScope::SelfOnly,
            DfsPlacementPolicy::new(DfsObjectPolicy::ReplicatedEventual, 2, desired_replicas)
                .unwrap(),
        )
        .unwrap();
    let intent_id = format!(
        "placement:{}:{}:{}",
        job.job_id, object.object_id, object.version
    );
    let control = runtime.shared_control_plane().unwrap();
    let read_job = || {
        control.with_client(|kv| {
            DfsControlPlaneStore::new(kv.as_mut())
                .placement_reconciliation(&object.file_system_id, &job.job_id)
                .unwrap()
                .unwrap()
        })
    };
    let shard_id = crate::DfsMetadataShardId::new(
        crate::select_metadata_shard_config_for_path(
            &object.file_system_id,
            &runtime.metadata_shards().unwrap(),
            &object.path,
        )
        .unwrap()
        .unwrap()
        .shard_id,
    );
    let objects = BTreeSet::from([object.object_id.clone()]);
    // A repair reply whose processing meets an advance of the primary's
    // metadata authority (each page's commit and each permit release is one)
    // is kept and processed again on the detached-send retry, 5 s doubling.
    // The waits below end on their events; their deadlines only name a stuck
    // run, so they leave room for that fallback.
    let stuck = Duration::from_secs(60);
    let deadline = Instant::now() + stuck;
    // Drive the job to completion: the executor owns its copies, the
    // coordinator and the primary run its pages.
    loop {
        let current = read_job();
        if current.state == DfsPlacementReconciliationState::Completed {
            break;
        }
        assert_ne!(
            current.state,
            DfsPlacementReconciliationState::Failed,
            "{current:?}"
        );
        assert!(Instant::now() < deadline, "the job completes: {current:?}");
        if current.state == DfsPlacementReconciliationState::Repairing {
            let seen = runtime
                .repair_executor_progress(&primary)
                .unwrap_or_default();
            let index = runtime
                .node_metadata(&primary)
                .unwrap()
                .repair_index_objects(&shard_id, &objects)
                .unwrap();
            if index
                .needs
                .iter()
                .any(|(_, need)| need.owner_intent_id.as_deref() == Some(intent_id.as_str()))
            {
                assert!(
                    runtime.wait_for_repair_executor_progress(&primary, seen, deadline),
                    "the job's repair made no progress: {current:?}"
                );
                continue;
            }
        }
        for owner in
            std::iter::once(&coordinator).chain((primary != coordinator).then_some(&primary))
        {
            let tick = runtime
                .maintenance_tick(
                    owner,
                    deadline
                        .saturating_duration_since(Instant::now())
                        .min(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT),
                )
                .unwrap();
            assert!(tick.outcome.is_ok(), "{owner}: {:?}", tick.outcome);
        }
    }
    let mut holder = runtime.metadata_primary_service(&object.path).unwrap();
    let owners = holder
        .metadata_backend()
        .unwrap()
        .intents_for_object(&object.object_id)
        .unwrap()
        .into_iter()
        .filter(|owner| {
            owner.target_version == object.version
                && owner.status == crate::DfsWriteIntentStatus::Committed
                && owner.publication.is_current()
                && owner.policy.desired_replicas == desired_replicas
        })
        .map(|owner| owner.intent_id)
        .collect::<Vec<_>>();
    assert_eq!(
        owners,
        std::slice::from_ref(&intent_id),
        "the job's placement intent is the object's only owner at its N"
    );
    let executor_root = runtime.data_dir(&primary).root();
    let failed_attempts = || {
        crate::repair_executor::repair_executor_status_sample(&executor_root, 64)
            .into_iter()
            .filter(|attempt| attempt.object_id == object.object_id && attempt.last_error.is_some())
            .collect::<Vec<_>>()
    };
    // The served sync's hand-back to the executor is observed.
    let (events, seen) = std::sync::mpsc::channel();
    let handed_back = std::sync::Mutex::new(events.clone());
    let awaited = (object.object_id.clone(), object.version.clone());
    let hook = crate::runtime_host::install_daemon_dfs_pre_dispatch_test_hook(
        runtime.data_dir(&primary),
        std::sync::Arc::new(move |point, _, _| {
            if let Point::AwaitRepairProgress { object_id, version } = point
                && (object_id, version) == (&awaited.0, &awaited.1)
            {
                let _ = handed_back.lock().unwrap().send(None);
            }
            Ok(())
        }),
    );
    // Another holder takes the job's placement permit, once the nodes' own
    // maintenance has released it.
    let permit_key = crate::placement_authority_permit_key(&object.file_system_id);
    let permit = loop {
        let mut publication = runtime.authority_publication(&primary).unwrap();
        let before = crate::placement::placement_permit_publication_revision(
            &publication.borrow_and_update(),
            &permit_key,
        );
        match holder.acquire_authoritative_placement_reconciliation(
            &object.file_system_id,
            &job.job_id,
            Some(&object.path),
        ) {
            Ok(Some((_, _, permit))) => break permit,
            Err(DfsError::PlacementPermitBusy { .. }) => assert!(
                runtime.wait_for_placement_permit_release(publication, before, deadline),
                "the nodes' maintenance released the placement permit"
            ),
            other => panic!("the completed job's placement permit: {other:?}"),
        }
    };
    let nodes = crate::test_support::DfsTestRuntime::ordered_node_ids(label, 4);
    if meets == HeldPermitMeets::Reply {
        // A reply that reaches the shard without ingress admission takes the
        // permit on the shard: it meets the held permit there and waits for
        // its release, recording no error.
        let replica = nodes.iter().find(|node| **node != primary).unwrap().clone();
        let event = holder
            .handle_repair_replica_response(
                replica.clone(),
                crate::DfsRepairReplicaResponse {
                    request_id: "in-shard-reply-behind-a-held-permit".into(),
                    intent_id: intent_id.clone(),
                    file_system_id: object.file_system_id.clone(),
                    object_id: object.object_id.clone(),
                    version: object.version.clone(),
                    replica_node_id: replica,
                    result: crate::DfsBlobTransferResult::Durable {
                        content_hash: object.content_hash.clone().unwrap(),
                    },
                    receipt_generation: 0,
                },
            )
            .unwrap();
        assert!(
            matches!(&event, crate::NetworkedDfsServiceEvent::RepairRejected { reason, .. }
                if reason.contains("placement permit is held")),
            "{event:?}"
        );
        let errors = failed_attempts();
        assert!(errors.is_empty(), "{errors:?}");
    }
    // Withdraw a receipt: the executor's repair of it meets the held permit
    // and waits for its release, recording no error.
    let withdrawn = match meets {
        HeldPermitMeets::Dispatch => primary.clone(),
        HeldPermitMeets::Reply => nodes.iter().find(|node| **node != primary).unwrap().clone(),
    };
    let repairs_sent = || {
        runtime
            .rpc_observations()
            .into_iter()
            .filter(|call| {
                call.route == crate::DFS_DATA_REPAIR_REPLICA_ROUTE
                    && call.source == primary
                    && call.target == withdrawn
                    && matches!(call.phase, crate::test_runtime::RpcPhase::BeforeDispatch)
            })
            .count()
    };
    let repairs_before = repairs_sent();
    holder
        .mark_remote_read_location_missing(
            &object.object_id,
            &object.version,
            &object.content_hash,
            &withdrawn,
        )
        .unwrap();
    let wait_deadline = Instant::now() + stuck;
    assert!(
        crate::repair_executor::wait_for_repair_executor_pass_until(
            &executor_root,
            wait_deadline,
            || crate::repair_executor::repair_executor_work(&executor_root).awaiting_authority,
        ),
        "the executor's repair waits for the permit's release: {:?}",
        crate::repair_executor::repair_executor_status_sample(&executor_root, 64)
    );
    // A repair to another replica takes no permit to send; only its reply
    // can have met it.
    assert_eq!(
        repairs_sent() > repairs_before,
        meets == HeldPermitMeets::Reply,
        "{meets:?}"
    );
    // Operator status shows the wait as a need only an edge releases.
    assert!(
        crate::repair_executor::wait_for_repair_executor_pass_until(
            &executor_root,
            wait_deadline,
            || {
                crate::repair_executor::repair_executor_status_sample(&executor_root, 64)
                    .iter()
                    .any(|attempt| {
                        attempt.object_id == object.object_id
                            && attempt.missing_replica_node_id == withdrawn
                            && !attempt.in_flight
                            && attempt.next_retry_unix_nanos == u64::MAX
                    })
            },
        ),
        "operator status shows the repair's wait: {:?}",
        crate::repair_executor::repair_executor_status_sample(&executor_root, 64)
    );
    let errors = failed_attempts();
    assert!(errors.is_empty(), "{errors:?}");
    // A served sync from another node waits for the executor.
    let requester = nodes.iter().find(|node| **node != primary).unwrap().clone();
    let mut client = runtime.client(&requester).unwrap();
    let path = object.path.clone();
    let sync = std::thread::spawn(move || {
        let result = client.posix_sync_file(&path, crate::DfsPosixSyncKind::File);
        drop(client);
        let _ = events.send(Some(result));
    });
    let first = seen
        .recv_timeout(stuck)
        .expect("the served sync neither handed back nor returned");
    assert!(
        first.is_none(),
        "the served sync returned while the permit was held: {first:?}"
    );
    let errors = failed_attempts();
    assert!(errors.is_empty(), "{errors:?}");
    // The holder releases the permit: it wakes the executor, whose repair
    // records the receipt, and the sync certifies.
    drop(permit);
    let certificate = loop {
        if let Some(result) = seen
            .recv_timeout(stuck)
            .expect("the served sync returns after the release")
        {
            break result;
        }
    }
    .expect("the served sync certifies after the release");
    sync.join().unwrap();
    drop(hook);
    assert!(
        crate::repair_executor::wait_for_repair_executor_pass_until(
            &executor_root,
            Instant::now() + stuck,
            || !crate::repair_executor::repair_executor_work(&executor_root).awaiting_authority,
        ),
        "the release's publication ends the executor's wait: {:?}",
        crate::repair_executor::repair_executor_status_sample(&executor_root, 64)
    );
    assert_eq!(certificate.content_evidence.intent_id, intent_id);
    assert_eq!(
        certificate.content_evidence.required_receipts,
        desired_replicas
    );
    assert_eq!(
        certificate.content_evidence.receipt_node_ids.len(),
        desired_replicas
    );
    assert!(
        certificate
            .content_evidence
            .receipt_node_ids
            .contains(&withdrawn)
    );
    let completed = read_job();
    assert_eq!(completed.last_error, None, "{completed:?}");
    assert_eq!(completed.state, DfsPlacementReconciliationState::Completed);
    let errors = failed_attempts();
    assert!(errors.is_empty(), "{errors:?}");
    drop(holder);
    drop(control);
    runtime.close().unwrap();
}

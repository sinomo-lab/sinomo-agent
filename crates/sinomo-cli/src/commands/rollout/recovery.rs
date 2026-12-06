use super::*;
use sinomo_runtime::rollout::{self as rollout, RolloutCoordinatorPlan, RolloutCoordinatorTarget};
pub(crate) use sinomo_runtime::rollout_host::cli::RecoveryOptions;

pub(super) fn append_prepared(
    paths: &SelfRolloutPaths,
    plan: &mut RolloutCoordinatorPlan,
    targets: Vec<(RolloutTarget, PreparedClusterBinaryRollout)>,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    let state = cluster::read_cluster_state_without_kv(&cluster_paths_from_defaults()?)?;
    if state.cluster_id != plan.cluster_id {
        return Err(CliError::ClusterReadOnly {
            detail: "rollout cluster changed during preparation".into(),
        });
    }
    for (target, mut prepared) in targets {
        let Some(preflight) = unavailable.preflight(&target)? else {
            continue;
        };
        intent::bind_member(plan, &target, &preflight.cluster_target.node_id)?;
        if plan
            .targets
            .iter()
            .any(|saved| saved.node_id == preflight.cluster_target.node_id)
        {
            continue;
        }
        // Each manifest is owned by exactly one node, even when artifacts are
        // shared by a platform group. Listener preservation follows that node.
        prepared.manifest.upload_id = format!("{}-{}", plan.id, preflight.cluster_target.node_id);
        prepared.manifest.port = preflight.status.port;
        let endpoints = rollout_restart_endpoints_from_state(
            &cluster_paths_from_defaults()?,
            &state,
            &preflight.cluster_target,
        );
        if let Some(port) = endpoints
            .iter()
            .find(|endpoint| {
                rollout_restart_endpoint_process(endpoint, &preflight.cluster_target)
                    == Some(sinomo_runtime::node::DAEMON_SHADOW_CLUSTER_ROLE)
            })
            .and_then(|endpoint| endpoint.address.rsplit_once(':')?.1.parse().ok())
        {
            prepared.manifest.shadow_port = port;
        }
        let artifacts = prepared
            .artifacts
            .iter()
            .map(|artifact| {
                let spec = prepared
                    .manifest
                    .artifact(&artifact.artifact_id)
                    .ok_or_else(|| CliError::Parse {
                        detail: "prepared artifact is missing from its manifest".into(),
                    })?;
                Ok(rollout::RolloutArtifactSource {
                    artifact_id: artifact.artifact_id.clone(),
                    path: rollout::cache_rollout_coordinator_artifact(paths, &artifact.path, spec)?,
                })
            })
            .collect::<Result<Vec<_>, CliError>>()?;
        let platform = build_target_from_daemon_status(
            target.label(),
            &preflight.status,
            plan.selection
                .as_ref()
                .and_then(|s| s.rust_target.as_deref()),
        )?;
        if platform.os != prepared.manifest.target_os
            || platform.arch != prepared.manifest.target_arch
        {
            return Err(CliError::ClusterReadOnly {
                detail: "rollout platform changed during preparation".into(),
            });
        }
        plan.targets.push(RolloutCoordinatorTarget {
            node_id: preflight.cluster_target.node_id,
            address: target.address,
            endpoint: target.endpoint,
            restart_endpoints: endpoints,
            was_voter: preflight.authority_target.is_some(),
            platform: Some(platform),
            manifest: prepared.manifest,
            artifacts,
            submitted: false,
            verified: false,
        });
    }
    plan.targets
        .sort_by_key(|target| target.node_id == state.local_node_id);
    intent::checkpoint_inventory(paths, plan, unavailable)?;
    Ok(())
}

pub(super) fn cancel(options: RecoveryOptions) -> Result<(), CliError> {
    let paths = rollout_paths_from_defaults()?;
    let _lock = rollout::lock_rollout_coordinator(&paths)?;
    let active = rollout::unfinished_rollout_coordinator_plan_ids(&paths)?;
    let id = match (options.id.as_deref(), active.as_slice()) {
        (Some(id), _) => Some(id),
        (None, [id]) => Some(id.as_str()),
        (None, []) => {
            println!("No active rollouts.");
            return Ok(());
        }
        (None, _) => {
            return Err(CliError::Parse {
                detail: "multiple active rollouts; select the rollout to cancel with --id".into(),
            });
        }
    };
    let mut plan = rollout::load_rollout_coordinator_plan(&paths, id)?;
    if plan.selection.as_ref().is_some_and(|s| {
        s.members
            .iter()
            .any(|m| m.progress == rollout::MemberProgress::Applying)
    }) {
        return Err(CliError::ClusterReadOnly {
            detail: "component application needs reconciliation before cancellation".into(),
        });
    }
    let state = cluster::read_cluster_state_without_kv(&cluster_paths_from_defaults()?)?;
    if state.cluster_id != plan.cluster_id {
        return Err(CliError::ClusterReadOnly {
            detail: "saved rollout belongs to another cluster".into(),
        });
    }
    if !plan.cancelled {
        for saved in plan.targets.iter().filter(|target| target.submitted) {
            let target = target(saved);
            let preflight = read_rollout_target_status_before_cluster_activation(&target)?;
            if preflight.cluster_target.cluster_id != plan.cluster_id {
                return Err(CliError::ClusterReadOnly {
                    detail: "saved rollout target changed cluster".into(),
                });
            }
            let expected = preflight.cluster_target;
            let is_voter = preflight.authority_target.is_some();
            let manifest = saved.manifest.clone();
            let label = target.label().to_string();
            let node_id = expected.node_id.clone();
            run_rollout_authority_readiness_with_wall_clock_guard(
                &label,
                &node_id,
                ROLLOUT_AUTHORITY_READINESS_TIMEOUT
                    .saturating_add(ROLLOUT_AUTHORITY_READINESS_GUARD_GRACE),
                move || {
                    wait_for_rollout_readiness_with_validator(
                        target.label(),
                        &expected,
                        RolloutAuthorityReadinessTiming::production(),
                        |timeout| read_rollout_target_status_with_timeout(&target, timeout),
                        |timeout| {
                            let deadline = Instant::now() + timeout;
                            let upload: rollout::RolloutUploadStatus =
                                send_rollout_object_rpc_value(
                                    &target,
                                    rollout::ROLLOUT_UPLOAD_STATUS_ROUTE,
                                    rollout::ROLLOUT_RPC_CATEGORY,
                                    &manifest,
                                    if is_voter { timeout / 2 } else { timeout },
                                )?;
                            if !upload.can_retire() {
                                return Err(CliError::ClusterReadOnly { detail: "plan cannot be cancelled without a terminal receipt and proof that no replacements are pending".into() });
                            }
                            if is_voter {
                                let remaining = rollout_authority_remaining(
                                    deadline,
                                    Instant::now(),
                                    "cancellation proof exhausted its budget",
                                )?;
                                probe_rollout_target_cluster_kv_authority_readiness(
                                    &expected, remaining,
                                )?;
                            }
                            Ok(())
                        },
                        Instant::now,
                        thread::sleep,
                        rollout_main_status_pid,
                    )
                },
            )?;
        }
        plan.cancelled = true;
        rollout::save_rollout_coordinator_plan(&paths, &plan)?;
    }
    println!("rollout {}: settled plan cancelled", plan.id);
    Ok(())
}

fn target(saved: &RolloutCoordinatorTarget) -> RolloutTarget {
    RolloutTarget {
        address: saved.address.clone(),
        endpoint: saved.endpoint.clone(),
        rollout_node_id: Some(saved.node_id.clone()),
        restart_endpoints: saved.restart_endpoints.clone(),
    }
}

fn expectation(saved: &RolloutCoordinatorTarget) -> RolloutProgressExpectation {
    RolloutProgressExpectation {
        source: saved.manifest.source.clone(),
        requested_at: saved.manifest.requested_at.clone(),
        source_head: None,
    }
}

fn current_matches(saved: &RolloutCoordinatorTarget, status: &DaemonStatus) -> bool {
    status
        .rollout
        .as_ref()
        .is_some_and(|status| expectation(saved).matches(status))
}

fn verify_target(
    plan: &RolloutCoordinatorPlan,
    saved: &RolloutCoordinatorTarget,
) -> Result<(), CliError> {
    let target = target(saved);
    let deadline = Instant::now() + ROLLOUT_AUTHORITY_READINESS_TIMEOUT;
    let status = read_during_rejoin(deadline, |timeout| {
        read_rollout_target_status_with_timeout(&target, timeout)
    })?;
    verify_target_with_status(plan, saved, &target, status)
}

/// Reconciliation after submission can span a daemon restart. Only observation
/// RPCs use this window; an upload is never reissued by this retry.
fn read_during_rejoin<T>(
    deadline: Instant,
    mut read: impl FnMut(Duration) -> Result<T, CliError>,
) -> Result<T, CliError> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(CliError::Network {
                address: "rollout receiver".into(),
                detail: "receipt observation deadline expired".into(),
            });
        }
        match read(remaining.min(DAEMON_JOIN_TIMEOUT)) {
            Err(error @ CliError::NetworkDelivery { .. }) => {
                if deadline.saturating_duration_since(Instant::now())
                    <= ROLLOUT_AUTHORITY_READINESS_POLL_INTERVAL
                {
                    return Err(error);
                }
                thread::sleep(ROLLOUT_AUTHORITY_READINESS_POLL_INTERVAL);
            }
            result => return result,
        }
    }
}

fn verify_target_with_status(
    plan: &RolloutCoordinatorPlan,
    saved: &RolloutCoordinatorTarget,
    target: &RolloutTarget,
    status: DaemonStatus,
) -> Result<(), CliError> {
    let preflight = classify_rollout_target(target, status, saved.was_voter)?;
    if preflight.cluster_target.cluster_id != plan.cluster_id
        || preflight.cluster_target.node_id != saved.node_id
    {
        return Err(CliError::ClusterReadOnly {
            detail: format!(
                "{} does not report the saved rollout's target and operation identity",
                saved.node_id
            ),
        });
    }
    let expected = RolloutAuthorityTarget {
        cluster_id: plan.cluster_id.clone(),
        node_id: saved.node_id.clone(),
    };
    rollout_authority_status_pid(&expected, &preflight.status)
        .map_err(|detail| CliError::ClusterReadOnly { detail })?;
    let response = if current_matches(saved, &preflight.status) {
        rollout_terminal_response(
            preflight.status.rollout.as_ref().expect("checked rollout"),
            &expectation(saved),
        )
    } else if saved.verified
        && plan.source_revision.is_some()
        && plan
            .selection
            .as_ref()
            .is_some_and(|s| matches!(s.input, rollout::CoordinatorInput::Repository))
    {
        // A later optional module handoff can own the current status. Recover
        // the exact daemon receipt, then check the live runtime and voter proof.
        let upload: rollout::RolloutUploadStatus = send_rollout_object_rpc_value(
            target,
            rollout::ROLLOUT_UPLOAD_STATUS_ROUTE,
            rollout::ROLLOUT_RPC_CATEGORY,
            &saved.manifest,
            DAEMON_JOIN_TIMEOUT,
        )?;
        if upload.can_retire() {
            upload.receipt.filter(|r| r.status == "accepted")
        } else {
            None
        }
    } else {
        None
    }
    .ok_or_else(|| CliError::ClusterReadOnly {
        detail: format!(
            "{} has no finalized receipt for this rollout",
            saved.node_id
        ),
    })?;
    let inputs = rollout_paths_from_defaults()?
        .root
        .join("coordinator/inputs")
        .join(&plan.id);
    let prepared = plan
        .source_revision
        .as_ref()
        .map(|rev| inputs.join("prepared").join(rev));
    let original = inputs.join("source");
    let source = prepared
        .as_deref()
        .filter(|p| p.is_dir())
        .or_else(|| original.is_dir().then_some(original.as_path()))
        .unwrap_or(&plan.source_repo);
    if let Some(revision) = plan.source_revision.as_deref() {
        validate_rollout_runtime_source_identity(
            target.label(),
            RolloutRuntimeSourceIdentity {
                repo: source,
                revision,
            },
            &preflight.status,
        )?;
    }
    ensure_rollout_target_authority_ready_after_acceptance(
        target,
        preflight.authority_target.as_ref(),
        None,
        saved.manifest.host_override.as_deref(),
        saved.manifest.port,
        &response,
    )?;
    if preflight.status.port != saved.manifest.port
        || saved
            .manifest
            .host_override
            .as_ref()
            .is_some_and(|host| host != &preflight.status.host)
    {
        return Err(CliError::ClusterReadOnly {
            detail: format!(
                "{} listener differs from its saved rollout settings",
                saved.node_id
            ),
        });
    }
    Ok(())
}

fn mark_binary_verified(plan: &mut RolloutCoordinatorPlan, index: usize) {
    let saved = &mut plan.targets[index];
    saved.verified = true;
    if let Some(selection) = &mut plan.selection
        && !matches!(selection.input, rollout::CoordinatorInput::Repository)
    {
        for m in selection
            .members
            .iter_mut()
            .filter(|m| m.node_id.as_ref() == Some(&saved.node_id))
        {
            m.progress = rollout::MemberProgress::Verified;
            m.last_verified_revision = Some(selection.revision.clone());
            m.awaiting_reconnect = false;
            m.detail = None;
        }
    }
}

pub(super) fn apply_prepared(
    paths: &SelfRolloutPaths,
    plan: &mut RolloutCoordinatorPlan,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    let state = cluster::read_cluster_state_without_kv(&cluster_paths_from_defaults()?)?;
    if state.cluster_id != plan.cluster_id {
        return Err(CliError::ClusterReadOnly {
            detail: "saved rollout belongs to a different cluster".into(),
        });
    }
    // A deferred target may precede a later, interrupted activation in the
    // saved order. Reconcile submitted work before starting any fresh upload.
    let mut order: Vec<_> = (0..plan.targets.len()).collect();
    order.sort_by_key(|&i| (!plan.targets[i].verified, !plan.targets[i].submitted));
    for index in order {
        let saved = plan.targets[index].clone();
        let target = target(&saved);
        let expected = RolloutAuthorityTarget {
            cluster_id: plan.cluster_id.clone(),
            node_id: saved.node_id.clone(),
        };
        let observation_deadline = Instant::now() + ROLLOUT_AUTHORITY_READINESS_TIMEOUT;
        let status = if saved.submitted && !saved.verified {
            // An unavailable status cannot clear a prior activation claim.
            read_during_rejoin(observation_deadline, |timeout| {
                read_rollout_target_status_with_timeout(&target, timeout)
            })
        } else {
            let Some(status) = unavailable.status(&target)? else {
                continue;
            };
            Ok(status)
        };
        if saved.verified {
            verify_target_with_status(plan, &saved, &target, status?)?;
            continue;
        }
        let matching = status
            .as_ref()
            .is_ok_and(|status| current_matches(&saved, status));
        if matching {
            observe(&target, &saved, &expected)?;
        } else {
            if saved.submitted {
                // Only this typed route proves that replay is protected by the
                // receiver's durable activation claim. Old daemons fail closed.
                let upload: rollout::RolloutUploadStatus =
                    read_during_rejoin(observation_deadline, |timeout| {
                        send_rollout_object_rpc_value(
                            &target,
                            rollout::ROLLOUT_UPLOAD_STATUS_ROUTE,
                            rollout::ROLLOUT_RPC_CATEGORY,
                            &saved.manifest,
                            timeout,
                        )
                    })?;
                if upload.activation_started || upload.receipt.is_some() {
                    observe(&target, &saved, &expected)?;
                    verify_target(plan, &saved)?;
                    mark_binary_verified(plan, index);
                    rollout::save_rollout_coordinator_plan(paths, plan)?;
                    continue;
                }
            }
            let preflight = if saved.submitted {
                read_rollout_target_status_before_cluster_activation(&target)?
            } else {
                rollout_activation_preflight(&target, status?)?
            };
            if preflight.cluster_target.cluster_id != plan.cluster_id {
                return Err(CliError::ClusterReadOnly {
                    detail: "rollout target changed cluster".into(),
                });
            }
            plan.targets[index].submitted = true;
            rollout::save_rollout_coordinator_plan(paths, plan)?;
            let prepared = PreparedClusterBinaryRollout {
                manifest: saved.manifest.clone(),
                artifacts: saved
                    .artifacts
                    .iter()
                    .map(|artifact| RolloutUploadSource {
                        artifact_id: artifact.artifact_id.clone(),
                        path: artifact.path.clone(),
                    })
                    .collect(),
            };
            let response = match send_prepared_daemon_rollout_binary(&target, &prepared, &expected)
            {
                Ok(response) => response,
                Err(error) if unavailable.unsent(&target, &error) => {
                    plan.targets[index].submitted = false;
                    rollout::save_rollout_coordinator_plan(paths, plan)?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if response.status != "accepted" {
                return Err(CliError::ClusterReadOnly {
                    detail: format!(
                        "{} rollout {}: {}",
                        saved.node_id, response.status, response.detail
                    ),
                });
            }
        }
        verify_target(plan, &saved)?;
        mark_binary_verified(plan, index);
        rollout::save_rollout_coordinator_plan(paths, plan)?;
        println!("{}: verified", saved.node_id);
    }
    Ok(())
}

fn observe(
    target: &RolloutTarget,
    saved: &RolloutCoordinatorTarget,
    expected: &RolloutAuthorityTarget,
) -> Result<(), CliError> {
    let restart = rollout_expected_restart_evidence(
        target,
        expected,
        saved.manifest.host_override.as_deref(),
        saved.manifest.port,
        saved.manifest.shadow_port,
    );
    let response = send_rollout_request_with_progress(
        target,
        "resumed rollout",
        expectation(saved),
        restart,
        |_| {
            Ok(ClusterRolloutBinaryResponse {
                status: "in-progress".into(),
                detail: "observing original request".into(),
                main_binary: PathBuf::new(),
                shadow_binary: PathBuf::new(),
                source_head: None,
            })
        },
    )?;
    if response.status != "accepted" {
        return Err(CliError::ClusterReadOnly {
            detail: format!(
                "{} rollout {}: {}",
                saved.node_id, response.status, response.detail
            ),
        });
    }
    Ok(())
}

pub(super) fn verify(options: RecoveryOptions) -> Result<(), CliError> {
    let paths = rollout_paths_from_defaults()?;
    if options.targets.is_empty() {
        let mut ids = match options.id {
            Some(id) => vec![id],
            None => rollout::unfinished_rollout_coordinator_plan_ids(&paths)?,
        };
        if ids.is_empty() {
            ids.push(rollout::load_rollout_coordinator_plan(&paths, None)?.id);
        }
        let mut pending = Vec::new();
        for id in ids {
            let plan = rollout::load_rollout_coordinator_plan(&paths, Some(&id))?;
            if plan.cancelled {
                return Err(CliError::ClusterReadOnly {
                    detail: format!("{id} was cancelled"),
                });
            }
            for saved in &plan.targets {
                verify_target(&plan, saved)?;
                println!("{}: verified", saved.node_id);
            }
            repository::verify_components(&plan)?;
            if !plan.complete() {
                pending.push(id);
            }
        }
        if !pending.is_empty() {
            return Err(CliError::ClusterReadOnly {
                detail: format!("rollouts awaiting verification: {}", pending.join(", ")),
            });
        }
    } else {
        let repo = options.repo.unwrap_or(paths.source_repo);
        let commit = options.commit.expect("validated commit");
        let options = RolloutOptions {
            targets: options.targets,
            ..Default::default()
        };
        let mut unavailable = UnavailableRolloutTargets::default();
        verify_revision(
            &rollout_cluster_targets(&options)?,
            &repo,
            &commit,
            &mut unavailable,
        )?;
        unavailable.require_all()?;
    }
    Ok(())
}

pub(super) fn verify_revision<'a>(
    targets: impl IntoIterator<Item = &'a RolloutTarget>,
    repo: &Path,
    commit: &str,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    for target in targets {
        let Some(preflight) = unavailable.preflight(target)? else {
            continue;
        };
        rollout_authority_status_pid(&preflight.cluster_target, &preflight.status)
            .map_err(|detail| CliError::ClusterReadOnly { detail })?;
        let response = ClusterRolloutBinaryResponse {
            status: "accepted".into(),
            detail: String::new(),
            main_binary: PathBuf::new(),
            shadow_binary: PathBuf::new(),
            source_head: None,
        };
        ensure_rollout_target_authority_ready_after_acceptance(
            target,
            preflight.authority_target.as_ref(),
            Some(RolloutRuntimeSourceIdentity {
                repo,
                revision: commit,
            }),
            None,
            preflight.status.port,
            &response,
        )?;
        println!(
            "{}: verified runtime {}",
            preflight.cluster_target.node_id, commit
        );
    }
    Ok(())
}

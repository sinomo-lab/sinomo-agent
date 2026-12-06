//! Persist the authorized selection before inventory and bind each prepared
//! upload to that same coordinator journal.
use super::*;
use sinomo_runtime::rollout::{
    self, CoordinatorInput, MemberProgress, RequestedRolloutMember, RolloutCoordinatorPlan,
    RolloutSelection,
};

fn invalid(error: impl ToString) -> CliError {
    CliError::ExternalCommand {
        command: "rollout coordinator".into(),
        detail: error.to_string(),
    }
}

fn inputs(paths: &SelfRolloutPaths, id: &str) -> PathBuf {
    paths.root.join("coordinator/inputs").join(id)
}

pub(super) fn begin_repository(path: &Path) -> Result<(), CliError> {
    begin(
        RolloutOptions {
            repo: Some(sinomo_runtime::build::rollout_repository_root(path).map_err(invalid)?),
            ..Default::default()
        },
        Some(CoordinatorInput::Repository),
        &mut UnavailableRolloutTargets::default(),
    )
}

pub(super) fn begin_native(options: RolloutModuleNativeDylibOptions) -> Result<(), CliError> {
    let explicit = !options.rollout.targets.is_empty();
    let mut unavailable = UnavailableRolloutTargets::default();
    begin(
        options.rollout,
        Some(CoordinatorInput::NativeModule(options.module_selector)),
        &mut unavailable,
    )?;
    if explicit {
        unavailable.require_all()?;
    }
    Ok(())
}

pub(super) fn begin_source(
    options: RolloutOptions,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    begin(options, Some(CoordinatorInput::Source), unavailable)
}

pub(super) fn begin_binary(
    options: RolloutOptions,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    begin(options, None, unavailable)
}

fn begin(
    options: RolloutOptions,
    input_kind: Option<CoordinatorInput>,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    validate_cluster_native_module_skip(&options)?;
    let paths = rollout_paths_from_defaults()?;
    let _lock = rollout::lock_rollout_coordinator(&paths)?;
    rollout::prune_rollout_coordinator_artifacts(&paths)?;
    let state = require_cluster_bootstrap_state()?;
    let targets = rollout_cluster_targets(&options)?;
    if targets.is_empty() {
        return Err(invalid("no rollout targets selected"));
    }
    let id = Id::generate().to_string();
    let root = inputs(&paths, &id);
    fs::create_dir_all(&root).map_err(invalid)?;
    let mut guard = sinomo_runtime::storage::scratch::ScratchPath::new(root.clone());
    let original = rollout_source_repo_from_options(&options)?;
    let (input, revision, original) = if input_kind.is_none() {
        let artifacts = rollout_prepare_artifacts(&options)?;
        let mut candidate = prepare_cluster_binary_rollout_for_target(
            artifacts.built_binary.display().to_string(),
            &artifacts.built_binary,
            &artifacts.native_dylib_modules,
            options.skip_native_modules,
            std::env::consts::OS.into(),
            std::env::consts::ARCH.into(),
            options.host.clone(),
            options.port,
            options.shadow_port,
            OffsetDateTime::now_utc()
                .format(&Rfc3339)
                .map_err(invalid)?,
        )?;
        candidate.manifest.host_override = options.host_explicit.then(|| options.host.clone());
        for artifact in candidate.artifacts {
            let spec = candidate
                .manifest
                .artifact(&artifact.artifact_id)
                .ok_or_else(|| invalid("artifact missing from binary template"))?;
            rollout::cache_rollout_coordinator_artifact(&paths, &artifact.path, spec)?;
        }
        let digest = format!("blake3:{}", hex_digest(&candidate.manifest.binary.blake3));
        (
            CoordinatorInput::Binary(candidate.manifest),
            digest,
            original,
        )
    } else {
        let original = fs::canonicalize(&original).map_err(invalid)?;
        let revision = if matches!(input_kind, Some(CoordinatorInput::Repository)) {
            let scratch = tempfile::tempdir().map_err(invalid)?;
            sinomo_runtime::build::repository_input_revision(&original, scratch.path())
                .map_err(invalid)?
        } else {
            sinomo_runtime::build::ensure_clean_git_worktree(&original).map_err(invalid)?;
            sinomo_runtime::build::build_source_head(&original).map_err(invalid)?
        };
        sinomo_runtime::build::pin_rollout_source(
            &original,
            &revision,
            &root.join("source"),
            matches!(input_kind, Some(CoordinatorInput::Repository)),
        )
        .map_err(invalid)?;
        (input_kind.expect("source input"), revision, original)
    };
    let members = targets
        .into_iter()
        .map(|target| {
            let node_id = target.rollout_node_id.clone().or_else(|| {
                if options.targets.is_empty() && target.endpoint.is_none() {
                    return Some(state.local_node_id.clone());
                }
                state
                    .members
                    .iter()
                    .find(|m| {
                        m.state.is_authorized()
                            && m.endpoints.iter().any(|e| e.address == target.address)
                    })
                    .map(|m| m.node_id.clone())
            });
            RequestedRolloutMember {
                components: Default::default(),
                native_activation: None,
                routed: target.rollout_node_id.is_some(),
                awaiting_reconnect: false,
                node_id,
                address: target.address,
                endpoint: target.endpoint,
                progress: MemberProgress::AwaitingInventory,
                last_verified_revision: None,
                detail: None,
            }
        })
        .collect();
    let mut plan = RolloutCoordinatorPlan {
        schema_version: 2,
        id,
        cluster_id: state.cluster_id,
        source_repo: original,
        source_revision: None,
        cancelled: false,
        targets: vec![],
        selection: Some(RolloutSelection {
            generation: 0,
            input,
            revision,
            members,
            host_override: options.host_explicit.then_some(options.host),
            port: options.port,
            shadow_port: options.shadow_port,
            rust_target: options.rust_target_override,
        }),
    };
    let history = rollout::rollout_coordinator_plans(&paths)?;
    plan.selection.as_mut().expect("new selection").generation = history
        .iter()
        .filter_map(|p| p.selection.as_ref().map(|s| s.generation))
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| invalid("rollout generation exhausted"))?;
    for member in &mut plan.selection.as_mut().expect("new selection").members {
        member.last_verified_revision = history
            .iter()
            .rev()
            .filter(|other| {
                other.cluster_id == plan.cluster_id && other.source_repo == plan.source_repo
            })
            .find_map(|other| {
                other
                    .selection
                    .as_ref()?
                    .members
                    .iter()
                    .find(|m| {
                        m.node_id.is_some()
                            && m.node_id == member.node_id
                            && m.progress == MemberProgress::Verified
                    })?
                    .last_verified_revision
                    .clone()
            });
    }
    if let Some(mut existing) = history
        .into_iter()
        .find(|p| !p.cancelled && !p.complete() && same_request(p, &plan))
    {
        println!("resuming rollout {}", existing.id);
        drop(guard);
        return execute(&paths, &mut existing, unavailable);
    }
    // Once published, the journal owns the pinned files across process exits.
    let published = rollout::save_rollout_coordinator_plan(&paths, &plan);
    if rollout::rollout_coordinator_plan_path(&paths, &plan.id)?.exists() {
        guard.disarm();
    }
    published?;
    println!(
        "rollout {} saved; recover with `sinomo rollout resume`",
        plan.id
    );
    execute(&paths, &mut plan, unavailable)
}

fn hex_digest(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub(super) fn route(member: &RequestedRolloutMember) -> RolloutTarget {
    RolloutTarget {
        address: member.address.clone(),
        endpoint: member.endpoint.clone(),
        rollout_node_id: if member.routed {
            member.node_id.clone()
        } else {
            None
        },
        restart_endpoints: Vec::new(),
    }
}

pub(super) fn checkpoint_inventory(
    paths: &SelfRolloutPaths,
    plan: &mut RolloutCoordinatorPlan,
    unavailable: &UnavailableRolloutTargets,
) -> Result<(), CliError> {
    if let Some(selection) = &mut plan.selection {
        for member in selection.members.iter_mut().filter(|m| !m.settled()) {
            if let Some(reason) = member
                .node_id
                .as_ref()
                .and_then(|n| unavailable.labels.get(n.as_str()))
                .or_else(|| unavailable.labels.get(&member.address))
            {
                member.awaiting_reconnect = true;
                member.detail = Some(reason.clone());
            }
        }
    }
    rollout::save_rollout_coordinator_plan(paths, plan)?;
    Ok(())
}

pub(super) fn bind_member(
    plan: &mut RolloutCoordinatorPlan,
    target: &RolloutTarget,
    node_id: &NodeId,
) -> Result<(), CliError> {
    let selection = plan
        .selection
        .as_mut()
        .ok_or_else(|| invalid("missing rollout selection"))?;
    let member = selection
        .members
        .iter_mut()
        .find(|m| {
            m.address == target.address
                || target.rollout_node_id().is_some() && m.node_id.as_ref() == Some(node_id)
        })
        .ok_or_else(|| invalid("target outside saved selection"))?;
    if member.node_id.as_ref().is_some_and(|id| id != node_id) {
        return Err(invalid("rollout target changed identity"));
    }
    member.node_id = Some(node_id.clone());
    Ok(())
}

fn execute(
    paths: &SelfRolloutPaths,
    plan: &mut RolloutCoordinatorPlan,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    if require_cluster_bootstrap_state()?.cluster_id != plan.cluster_id {
        return Err(invalid("saved rollout belongs to a different cluster"));
    }
    if plan.cancelled {
        return Err(invalid("this rollout was cancelled"));
    }
    if plan.selection.is_none() {
        return recovery::apply_prepared(paths, plan, unavailable);
    }
    if plan.complete() {
        return Ok(());
    }
    reconcile_conflicts(paths, plan)?;
    if plan.complete() {
        return Ok(());
    }
    if std::env::var_os("SINOMO_ROLLOUT_RECONNECT_WORKER").is_some()
        && !plan.selection.as_ref().is_some_and(|s| {
            s.members
                .iter()
                .any(|m| !m.settled() && m.awaiting_reconnect)
        })
    {
        return Ok(());
    }

    let selection = plan.selection.clone().expect("checked selection");
    let root = inputs(paths, &plan.id);
    let options = RolloutOptions {
        repo: Some(root.join("source")),
        host: selection
            .host_override
            .clone()
            .unwrap_or_else(|| RolloutOptions::default().host),
        host_explicit: selection.host_override.is_some(),
        port: selection.port,
        shadow_port: selection.shadow_port,
        rust_target_override: selection.rust_target.clone(),
        ..Default::default()
    };
    let pending: Vec<_> = selection
        .members
        .iter()
        .filter(|m| !m.settled())
        .map(route)
        .collect();
    let new: Vec<_> = pending
        .iter()
        .filter(|t| {
            !plan
                .targets
                .iter()
                .any(|s| Some(&s.node_id) == t.rollout_node_id() || s.address == t.address)
        })
        .cloned()
        .collect();
    let result = (|| {
        match &selection.input {
            CoordinatorInput::Repository => {
                repository::apply_selection(paths, plan, &root, &pending, unavailable)?
            }
            CoordinatorInput::NativeModule(selector) => {
                check_source(&root, &selection.revision)?;
                let nodes = repository::inventory_members(paths, plan, &pending, unavailable)?;
                repository::reconcile_native_activations(paths, plan, &nodes)?;
                let selected: Vec<_> = plan
                    .selection
                    .as_ref()
                    .unwrap()
                    .members
                    .iter()
                    .filter(|m| !m.settled() && !unavailable.contains(&route(m)))
                    .map(|m| {
                        m.node_id
                            .as_ref()
                            .map_or(m.address.as_str(), |id| id.as_str())
                            .to_owned()
                    })
                    .collect();
                if !selected.is_empty() {
                    rollout_native_module_targets(
                        RolloutModuleNativeDylibOptions {
                            module_selector: selector.clone(),
                            rollout: RolloutOptions {
                                targets: selected,
                                ..options.clone()
                            },
                        },
                        None,
                        unavailable,
                        Some(plan),
                    )?;
                    let applied =
                        repository::inventory_members(paths, plan, &pending, unavailable)?;
                    repository::reconcile_native_activations(paths, plan, &applied)?;
                }
            }
            CoordinatorInput::Source => {
                check_source(&root, &selection.revision)?;
                prepare_source_targets(&options, new, plan, unavailable)?;
                recovery::apply_prepared(paths, plan, unavailable)?;
            }
            CoordinatorInput::Binary(manifest) => {
                let artifacts = manifest
                    .artifacts()
                    .map(|a| RolloutUploadSource {
                        artifact_id: a.artifact_id.clone(),
                        path: paths
                            .root
                            .join("coordinator/artifacts")
                            .join(hex_digest(&a.blake3)),
                    })
                    .collect();
                let prepared = PreparedClusterBinaryRollout {
                    manifest: manifest.clone(),
                    artifacts,
                };
                let mut candidates = Vec::new();
                for target in new {
                    let Some(status) = unavailable.status(&target)? else {
                        continue;
                    };
                    if status.target_os.as_deref() != Some(&manifest.target_os)
                        || status.target_arch.as_deref() != Some(&manifest.target_arch)
                    {
                        return Err(invalid(format!(
                            "binary platform mismatch on {}",
                            target.label()
                        )));
                    }
                    candidates.push((target, prepared.clone()));
                }
                recovery::append_prepared(paths, plan, candidates, unavailable)?;
                recovery::apply_prepared(paths, plan, unavailable)?;
            }
        }
        Ok(())
    })();
    let sel = plan.selection.as_mut().expect("saved selection");
    for m in sel.members.iter_mut().filter(|m| !m.settled()) {
        let binary = plan
            .targets
            .iter()
            .find(|t| Some(&t.node_id) == m.node_id.as_ref());
        m.awaiting_reconnect = unavailable.contains(&route(m))
            || m.node_id
                .as_ref()
                .is_some_and(|id| unavailable.labels.contains_key(id.as_str()));
        // A connection failure while reading the receipt is a retry of
        // observation. The submitted upload retains its original identity.
        let outstanding =
            m.native_activation.is_some() || binary.is_some_and(|t| t.submitted && !t.verified);
        if outstanding
            && matches!(
                &result,
                Err(CliError::NetworkDelivery { .. }
                    | CliError::DaemonNotRunning { .. }
                    | CliError::Network { .. })
            )
        {
            m.awaiting_reconnect = true;
        }
        if m.awaiting_reconnect {
            if m.progress != MemberProgress::Applying
                && !binary.is_some_and(|t| t.submitted && !t.verified)
            {
                let cause = m
                    .node_id
                    .as_ref()
                    .and_then(|id| unavailable.labels.get(id.as_str()))
                    .or_else(|| unavailable.labels.get(&m.address));
                m.detail = Some(format!(
                    "waiting for reconnect before dispatch: {}",
                    cause.map(String::as_str).unwrap_or("target unavailable")
                ));
            } else {
                m.detail =
                    Some("target unavailable; reconcile the original operation receipt".into());
            }
        } else if result.is_ok()
            && !matches!(sel.input, CoordinatorInput::Repository)
            && binary.is_some_and(|t| t.verified)
        {
            m.progress = MemberProgress::Verified;
            m.last_verified_revision = Some(sel.revision.clone());
            m.detail = None;
        } else if let Err(error) = &result {
            m.detail = Some(error.to_string());
        }
    }
    rollout::save_rollout_coordinator_plan(paths, plan)?;
    result?;
    println!("rollout {}: {}", plan.id, summary(plan));
    if plan
        .selection
        .as_ref()
        .is_some_and(|s| s.members.iter().all(|m| !m.settled()))
    {
        unavailable.require_all()?;
    }
    Ok(())
}

pub(super) fn check_source(root: &Path, revision: &str) -> Result<(), CliError> {
    let source = root.join("source");
    if sinomo_runtime::build::build_source_head(&source).map_err(invalid)? != revision {
        return Err(invalid("pinned rollout source changed"));
    }
    sinomo_runtime::build::ensure_clean_git_worktree(&source).map_err(invalid)
}

pub(super) fn resume(id: Option<&str>) -> Result<(), CliError> {
    let paths = rollout_paths_from_defaults()?;
    let _lock = rollout::acquire_rollout_coordinator(
        &paths,
        std::env::var_os("SINOMO_ROLLOUT_RECONNECT_WORKER").is_some(),
    )?;
    rollout::prune_rollout_coordinator_artifacts(&paths)?;
    let ids = match id {
        Some(id) => vec![id.to_string()],
        None => rollout::unfinished_rollout_coordinator_plan_ids(&paths)?,
    };
    let mut errors = Vec::new();
    for id in ids {
        let mut plan = rollout::load_rollout_coordinator_plan(&paths, Some(&id))?;
        let mut unavailable = UnavailableRolloutTargets::default();
        if let Err(error) =
            execute(&paths, &mut plan, &mut unavailable).and_then(|_| unavailable.require_all())
        {
            errors.push(format!("{id}: {error}"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(invalid(errors.join("\n")))
    }
}

fn same_request(a: &RolloutCoordinatorPlan, b: &RolloutCoordinatorPlan) -> bool {
    let (Some(a_input), Some(b_input)) = (&a.selection, &b.selection) else {
        return false;
    };
    let same_input = match (&a_input.input, &b_input.input) {
        (CoordinatorInput::Binary(x), CoordinatorInput::Binary(y)) => {
            x.binary == y.binary
                && x.native_dylib_modules == y.native_dylib_modules
                && x.target_arch == y.target_arch
                && x.target_os == y.target_os
        }
        (CoordinatorInput::NativeModule(x), CoordinatorInput::NativeModule(y)) => x == y,
        (CoordinatorInput::Repository, CoordinatorInput::Repository)
        | (CoordinatorInput::Source, CoordinatorInput::Source) => true,
        _ => false,
    };
    let keys = |s: &RolloutSelection| {
        s.members
            .iter()
            .map(|m| {
                m.node_id
                    .as_ref()
                    .map_or(m.address.as_str(), |id| id.as_str())
                    .to_owned()
            })
            .collect::<BTreeSet<_>>()
    };
    a.cluster_id == b.cluster_id
        && a.source_repo == b.source_repo
        && same_input
        && a_input.revision == b_input.revision
        && a_input.host_override == b_input.host_override
        && a_input.port == b_input.port
        && a_input.shadow_port == b_input.shadow_port
        && a_input.rust_target == b_input.rust_target
        && keys(a_input) == keys(b_input)
}

fn summary(plan: &RolloutCoordinatorPlan) -> String {
    let Some(selection) = &plan.selection else {
        return format!(
            "{} of {} targets verified",
            plan.targets.iter().filter(|t| t.verified).count(),
            plan.targets.len()
        );
    };
    let count = |state| {
        selection
            .members
            .iter()
            .filter(|m| m.progress == state)
            .count()
    };
    let mut result = format!(
        "{} of {} targets verified",
        count(MemberProgress::Verified),
        selection.members.len()
    );
    for (phase, label) in [
        (
            MemberProgress::NoInstallation,
            "without an applicable installation",
        ),
        (MemberProgress::Superseded, "superseded before dispatch"),
    ] {
        let n = count(phase);
        if n != 0 {
            result.push_str(&format!(", {n} {label}"));
        }
    }
    result
}

fn reconcile_conflicts(
    paths: &SelfRolloutPaths,
    plan: &mut RolloutCoordinatorPlan,
) -> Result<(), CliError> {
    for id in rollout::unfinished_rollout_coordinator_plan_ids(paths)? {
        if id == plan.id {
            continue;
        }
        let mut other = rollout::load_rollout_coordinator_plan(paths, Some(&id))?;
        if other.cluster_id != plan.cluster_id {
            continue;
        }
        if other.targets.iter().any(|t| t.submitted && !t.verified)
            || other.selection.as_ref().is_some_and(|s| {
                s.members
                    .iter()
                    .any(|m| m.progress == MemberProgress::Applying)
            })
        {
            return Err(invalid(format!(
                "rollout {id} has an outstanding activation; reconcile its receipt first"
            )));
        }
        let Some(previous) = other.selection.as_mut() else {
            return Err(invalid(format!(
                "resume or cancel legacy rollout {id} first"
            )));
        };
        let current = plan.selection.as_mut().expect("checked selection");
        if matches!((&previous.input,&current.input),(CoordinatorInput::NativeModule(a),CoordinatorInput::NativeModule(b)) if a!=b)
        {
            continue;
        }
        if plan.source_repo != other.source_repo
            || std::mem::discriminant(&previous.input) != std::mem::discriminant(&current.input)
        {
            continue;
        }
        if matches!(current.input, CoordinatorInput::Repository) {
            let (old, next) = if previous.generation < current.generation {
                (&previous.revision, &plan.id)
            } else {
                (&current.revision, &other.id)
            };
            let pinned = inputs(paths, next).join("source");
            let head = sinomo_runtime::build::build_source_head(&pinned).map_err(invalid)?;
            if !sinomo_runtime::build::contains_source_revision(&pinned, old, &head)
                .map_err(invalid)?
            {
                continue;
            }
        }
        if previous.generation < current.generation {
            if supersede(&mut other, plan) {
                rollout::save_rollout_coordinator_plan(paths, &other)?;
            }
        } else if supersede(plan, &other) {
            rollout::save_rollout_coordinator_plan(paths, plan)?;
        }
    }
    Ok(())
}

fn supersede(older: &mut RolloutCoordinatorPlan, newer: &RolloutCoordinatorPlan) -> bool {
    let previous = older.selection.as_mut().expect("stored intent");
    let current = newer.selection.as_ref().expect("stored intent");
    let mut changed = false;
    for m in previous.members.iter_mut().filter(|m| {
        !m.settled()
            && m.progress != MemberProgress::Applying
            && m.native_activation.is_none()
            && m.components.is_empty()
    }) {
        if older.targets.iter().any(|t| {
            t.submitted && (Some(&t.node_id) == m.node_id.as_ref() || t.address == m.address)
        }) {
            continue;
        }
        if current
            .members
            .iter()
            .any(|n| m.node_id.is_some() && m.node_id == n.node_id || m.address == n.address)
        {
            m.progress = MemberProgress::Superseded;
            m.awaiting_reconnect = false;
            m.detail = Some(format!("superseded before activation by {}", newer.id));
            changed = true;
        }
    }
    older.targets.retain(|t| {
        t.submitted
            || !previous.members.iter().any(|m| {
                m.progress == MemberProgress::Superseded && m.node_id.as_ref() == Some(&t.node_id)
            })
    });
    changed
}

fn member_report(plan: &RolloutCoordinatorPlan, m: &RequestedRolloutMember) -> serde_json::Value {
    let saved = plan
        .targets
        .iter()
        .find(|t| Some(&t.node_id) == m.node_id.as_ref() || t.address == m.address);
    let phase = match m.progress {
        MemberProgress::Verified => "verified",
        MemberProgress::NoInstallation => "no-installation",
        MemberProgress::Superseded => "superseded",
        MemberProgress::Applying => "reconcile-components",
        _ if saved.is_some_and(|t| t.submitted && !t.verified) => "reconcile-receipt",
        _ if saved.is_some_and(|t| t.verified) => "awaiting-components",
        _ if saved.is_some() => "ready-to-upload",
        _ => "awaiting-inventory",
    };
    serde_json::json!({
        "node": m.node_id, "address": m.address, "phase": phase,
        "last_verified_revision": m.last_verified_revision, "reason": m.detail,
        "components": m.components
    })
}

pub(super) fn status(id: Option<&str>, json: bool) -> Result<(), CliError> {
    let paths = rollout_paths_from_defaults()?;
    let ids = match id {
        Some(id) => vec![id.to_owned()],
        None => rollout::unfinished_rollout_coordinator_plan_ids(&paths)?,
    };
    let mut reports = Vec::new();
    for id in ids {
        let plan = rollout::load_rollout_coordinator_plan(&paths, Some(&id))?;
        let members: Vec<_> = if let Some(s) = &plan.selection {
            s.members.iter().map(|m| member_report(&plan, m)).collect()
        } else {
            plan.targets.iter().map(|target| {
                let phase=if target.verified {"verified"} else if target.submitted {"reconcile-receipt"} else {"ready-to-upload"};
                serde_json::json!({
                    "node": target.node_id,
                    "address": target.address,
                    "phase": phase,
                    "last_verified_revision": if target.verified { plan.source_revision.as_deref() } else { None },
                })
            }).collect()
        };
        let revision = plan
            .selection
            .as_ref()
            .map(|s| s.revision.as_str())
            .or(plan.source_revision.as_deref());
        let components = match plan.selection.as_ref().map(|s| &s.input) {
            Some(CoordinatorInput::Repository) => "installed repository components",
            Some(CoordinatorInput::NativeModule(module)) => module.as_str(),
            _ => "daemon and selected native modules",
        };
        let state = if plan.cancelled {
            "cancelled"
        } else if plan.complete() {
            "settled"
        } else {
            "active"
        };
        if !json {
            println!(
                "{}  {}  {}  {}  {}",
                plan.id,
                state,
                plan.source_repo.display(),
                revision.unwrap_or("prebuilt"),
                summary(&plan)
            );
            for m in &members {
                println!(
                    "  {}  {}  last verified {}  {}",
                    m["node"].as_str().or(m["address"].as_str()).unwrap_or("?"),
                    m["phase"].as_str().unwrap_or("?"),
                    m["last_verified_revision"].as_str().unwrap_or("unknown"),
                    m["reason"].as_str().unwrap_or("")
                );
            }
        }
        reports.push(serde_json::json!({
            "id": id, "state": state, "components": components, "repository": plan.source_repo,
            "requested_revision": revision, "summary": summary(&plan), "members": members
        }));
    }
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&reports).map_err(invalid)?
        );
    } else if reports.is_empty() {
        println!("No active rollouts.");
        super::rollout_status()?;
    }
    Ok(())
}

pub(super) fn preview(options: RolloutOptions) -> Result<(), CliError> {
    let state = require_cluster_bootstrap_state()?;
    let expected = RolloutAuthorityTarget {
        cluster_id: state.cluster_id.clone(),
        node_id: state.local_node_id.clone(),
    };
    let (_, _, voters) =
        read_rollout_authoritative_raft_config(&expected, DAEMON_CLUSTER_KV_TXN_TIMEOUT)?;
    let mut unavailable = UnavailableRolloutTargets::default();
    let mut reachable = BTreeMap::new();
    for voter in &voters {
        let t = RolloutTarget::routed_node(voter.clone());
        if let Some(status) = unavailable.status(&t)? {
            let identity = RolloutAuthorityTarget {
                cluster_id: state.cluster_id.clone(),
                node_id: voter.clone(),
            };
            rollout_main_status_pid(&identity, &status).map_err(invalid)?;
            reachable.insert(voter.clone(), status);
        }
    }
    let quorum = sinomo_runtime::kv::cluster_kv_raft_quorum_size(voters.len());
    let mut rows = Vec::new();
    for t in rollout_cluster_targets(&options)? {
        let observed = match t.rollout_node_id().and_then(|id| reachable.get(id)) {
            Some(status) => Some(status.clone()),
            None => unavailable.status(&t)?,
        };
        let id = t.rollout_node_id().cloned().or_else(|| {
            observed
                .as_ref()?
                .cluster
                .as_ref()
                .map(|c| c.node_id.clone())
        });
        let voter = id.as_ref().is_some_and(|id| voters.contains(id));
        let remaining =
            reachable.len() - usize::from(id.as_ref().is_some_and(|id| reachable.contains_key(id)));
        let effect = if observed.is_none() {
            "awaiting inventory"
        } else if voter && remaining < quorum {
            "restart can interrupt quorum writes"
        } else {
            "restart within observed quorum capacity"
        };
        if !options.json {
            println!(
                "{}  {effect}  ({remaining} reachable voters during restart, {quorum} required)",
                t.label()
            );
        }
        rows.push(serde_json::json!({"address":t.label(),"node":id,"voter":voter,"can_stage":observed.is_some(),"remaining_reachable_voters":remaining,"effect":effect}));
    }
    if !options.json {
        println!(
            "Voters activate sequentially. The next activation waits for stable current-term readiness."
        );
    }
    if options.json {
        println!(
            "{}",
            serde_json::json!({
                "configured_voters": voters.len(), "reachable_voters": reachable.len(), "quorum": quorum,
                "activation_policy": "sequential voter restart with stable current-term readiness",
                "members": rows
            })
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection(nodes: &[NodeId]) -> RolloutCoordinatorPlan {
        RolloutCoordinatorPlan {
            schema_version: 2,
            id: Id::generate().to_string(),
            cancelled: false,
            cluster_id: Id::from_legacy_named("rollout-selection-test").unwrap(),
            source_repo: PathBuf::from("fixture"),
            source_revision: None,
            targets: Vec::new(),
            selection: Some(RolloutSelection {
                generation: 1,
                revision: "a".repeat(40),
                input: CoordinatorInput::Source,
                host_override: None,
                port: 21353,
                shadow_port: 21354,
                rust_target: None,
                members: nodes
                    .iter()
                    .map(|node| RequestedRolloutMember {
                        components: BTreeMap::new(),
                        native_activation: None,
                        node_id: Some(node.clone()),
                        address: node.to_string(),
                        endpoint: None,
                        routed: true,
                        progress: MemberProgress::AwaitingInventory,
                        awaiting_reconnect: true,
                        last_verified_revision: None,
                        detail: None,
                    })
                    .collect(),
            }),
        }
    }

    #[test]
    fn supersession_respects_the_selected_members_and_unresolved_effects() {
        let nodes = [Id::generate(), Id::generate(), Id::generate()];
        let mut older = selection(&nodes);
        let mut newer = selection(&nodes[..2]);
        let mut same = selection(&nodes);
        same.selection.as_mut().unwrap().members.reverse();
        assert!(same_request(&same, &older));
        assert!(!same_request(&newer, &older));
        older.selection.as_mut().unwrap().members[0].progress = MemberProgress::Applying;
        newer.selection.as_mut().unwrap().generation = 2;
        assert!(supersede(&mut older, &newer));
        let members = &older.selection.as_ref().unwrap().members;
        assert_eq!(members[0].progress, MemberProgress::Applying);
        assert_eq!(members[1].progress, MemberProgress::Superseded);
        assert!(!members[1].awaiting_reconnect);
        assert_eq!(members[2].progress, MemberProgress::AwaitingInventory);
        assert!(!older.complete());
    }
}

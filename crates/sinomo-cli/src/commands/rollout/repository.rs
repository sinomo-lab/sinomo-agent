//! Repository shorthand plans from installed state and delegates effects to the
//! ordinary build, module, desktop and quorum-aware rollout paths.
use super::*;
use sinomo_runtime::build::{self, ManagedFastForward};
use sinomo_runtime::module::{ModuleId, ModuleObservationsResponse};
use sinomo_runtime::rollout_host::cli::DesktopOptions;
use std::collections::{BTreeMap, BTreeSet};

fn invalid(message: impl ToString) -> CliError {
    CliError::Parse {
        detail: message.to_string(),
    }
}

struct Target {
    address: RolloutTarget,
    id: String,
    status: DaemonStatus,
}

impl Target {
    fn platform(&self) -> Result<BuildTarget, CliError> {
        build_target_from_daemon_status(self.address.label(), &self.status, None)
    }
}

fn targets(unavailable: &mut UnavailableRolloutTargets) -> Result<Vec<Target>, CliError> {
    let mut result = Vec::new();
    for address in rollout_cluster_targets(&RolloutOptions::default())? {
        let Some(status) = unavailable.status(&address)? else {
            continue;
        };
        let id = address
            .rollout_node_id()
            .map(ToString::to_string)
            .or_else(|| status.cluster.as_ref().map(|c| c.node_id.to_string()))
            .unwrap_or_else(|| address.address.clone());
        result.push(Target {
            address,
            id,
            status,
        });
    }
    if result.is_empty() {
        unavailable.require_all()?;
        return Err(invalid("No installed rollout targets were discovered."));
    }
    Ok(result)
}

fn observations(target: &Target) -> Result<ModuleObservationsResponse, CliError> {
    use sinomo_runtime::module::{
        MODULE_OBSERVATIONS_ROUTE, MODULE_UI_RPC_CATEGORY, ModuleObservationsRequest,
    };
    send_rollout_object_rpc_value(
        &target.address,
        MODULE_OBSERVATIONS_ROUTE,
        MODULE_UI_RPC_CATEGORY,
        &ModuleObservationsRequest::default(),
        DAEMON_JOIN_TIMEOUT,
    )
}

#[derive(Clone)]
pub(super) enum InstalledNative {
    Active(String),
    Cached(String),
}

fn native_installations(
    observed: ModuleObservationsResponse,
) -> Result<BTreeMap<ModuleId, InstalledNative>, CliError> {
    let mut installed = BTreeMap::new();
    for entry in observed.inactive_cache.map_err(invalid)? {
        installed.insert(entry.module_id, InstalledNative::Cached(entry.content_hash));
    }
    for state in observed.native_dylib.map_err(invalid)? {
        installed.insert(state.module_id, InstalledNative::Active(state.content_hash));
    }
    Ok(installed)
}

fn send_module_update<Req>(
    target: &RolloutTarget,
    route: &str,
    request: Req,
) -> Result<String, CliError>
where
    Req: serde::Serialize + Send + Sync + 'static,
{
    use sinomo_runtime::daemon::{
        send_daemon_rpc_shared_value, send_daemon_rpc_shared_value_to_endpoint,
        send_daemon_rpc_shared_value_to_target,
    };
    let request = Arc::new(request);
    let category = sinomo_runtime::rollout::ROLLOUT_RPC_CATEGORY;
    match resolve_rollout_node_dispatch(target)? {
        RolloutNodeDispatch::LocalMain(status) => send_daemon_rpc_shared_value(
            &status.address,
            route,
            category,
            request,
            DAEMON_ROLLOUT_TIMEOUT,
        ),
        RolloutNodeDispatch::Routed(id) => send_daemon_rpc_shared_value_to_target(
            &id,
            route,
            category,
            request,
            DAEMON_ROLLOUT_TIMEOUT,
        ),
        RolloutNodeDispatch::Direct => match &target.endpoint {
            Some(endpoint) => send_daemon_rpc_shared_value_to_endpoint(
                endpoint,
                route,
                category,
                request,
                DAEMON_ROLLOUT_TIMEOUT,
            ),
            None => send_daemon_rpc_shared_value(
                &target.address,
                route,
                category,
                request,
                DAEMON_ROLLOUT_TIMEOUT,
            ),
        },
    }
    .map_err(Into::into)
}

pub(super) fn deliver_if_cached(
    target: &RolloutTarget,
    request: &ClusterRolloutNativeDylibModuleRequest,
    state: &InstalledNative,
) -> Result<bool, CliError> {
    let id = ModuleId::new(&request.artifact.module_id)
        .or_else(|_| ModuleId::from_legacy_named(&request.artifact.module_id))
        .map_err(invalid)?;
    let hash = build::build_content_hash(&request.artifact.library);
    match state {
        InstalledNative::Active(expected) => {
            if expected == &hash {
                println!("{}: module {id} already current", target.label());
                return Ok(true);
            }
            Ok(false)
        }
        InstalledNative::Cached(expected) => {
            let update = sinomo_runtime::rollout::CachedModuleUpdate {
                artifact: request.artifact.clone(),
                expected_hash: expected.clone(),
            };
            let received = send_module_update(
                target,
                sinomo_runtime::rollout::ROLLOUT_CACHED_MODULE_ROUTE,
                update,
            )?;
            if received != hash {
                return Err(invalid(
                    "Cached module receipt does not match its build artifact.",
                ));
            }
            println!("{}: updated inactive module {id}", target.label());
            Ok(true)
        }
    }
}

type ModuleTargets = BTreeMap<ModuleId, BTreeMap<String, InstalledNative>>;

fn ship_native(
    source: &Path,
    selected: ModuleTargets,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    for (module, nodes) in selected {
        rollout_native_module_targets(
            RolloutModuleNativeDylibOptions {
                module_selector: module.to_string(),
                rollout: RolloutOptions {
                    repo: Some(source.to_owned()),
                    targets: nodes.keys().cloned().collect(),
                    ..Default::default()
                },
            },
            Some(&nodes),
            unavailable,
        )?;
    }
    Ok(())
}

fn optional_product_modules(
    source: &Path,
    members: &[Target],
    inventory: &Inventory,
) -> Result<ModuleTargets, CliError> {
    let mut by_platform = BTreeMap::new();
    let mut selected = ModuleTargets::new();
    for node in members {
        let platform = node.platform()?;
        let optional = match by_platform.entry(platform.clone()) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                let ids = |selection| -> Result<BTreeSet<ModuleId>, CliError> {
                    Ok(
                        discover_native_dylib_outputs("cargo", source, &platform, selection)
                            .map_err(invalid)?
                            .into_iter()
                            .filter_map(|o| o.native_dylib.map(|m| m.module_id))
                            .collect(),
                    )
                };
                let optional = ids(NativeModuleSelection::All)?
                    .difference(&ids(NativeModuleSelection::Default)?)
                    .cloned()
                    .collect::<BTreeSet<_>>();
                e.insert(optional)
            }
        };
        if !optional.is_empty() {
            for (module, state) in &inventory[&node.id].0 {
                if optional.contains(module) {
                    selected
                        .entry(module.clone())
                        .or_default()
                        .insert(node.id.clone(), state.clone());
                }
            }
        }
    }
    Ok(selected)
}

fn module_root(data: &SinomoDataDir) -> PathBuf {
    build::BuildPaths::new(data.root()).managed_modules()
}

pub(super) fn remember_native(
    source: &build::PreparedBuildSource,
    id: &ModuleId,
) -> Result<(), CliError> {
    // The product checkout already owns its bundled native modules.
    if source
        .source_repo
        .join("crates/sinomo/Cargo.toml")
        .is_file()
        && source
            .source_repo
            .join("crates/sinomo-cli/Cargo.toml")
            .is_file()
    {
        return Ok(());
    }
    let data = SinomoDataDir::from_env_or_home()?;
    let revision = source
        .source
        .revision
        .as_deref()
        .ok_or_else(|| invalid("Missing module source revision."))?;
    let managed = module_root(&data).join(id.as_str());
    let scratch = tempfile::tempdir().map_err(invalid)?;
    let original = build::original_revision_at(&source.source_repo, revision, scratch.path())
        .map_err(invalid)?;
    build::remember_module_repository(&managed, &source.source_repo, &original, None)
        .map_err(invalid)
}

pub(crate) fn record_package_source(
    data: &Path,
    package: &Path,
    id: &ModuleId,
    hash: &str,
) -> Result<(), String> {
    let absolute = fs::canonicalize(package).map_err(|e| e.to_string())?;
    let directory = if absolute.is_dir() {
        absolute.as_path()
    } else {
        absolute.parent().ok_or("package has no parent")?
    };
    if !directory.ancestors().any(|p| p.join(".git").exists()) {
        return Ok(());
    }
    let repo = build::rollout_repository_root(directory).map_err(|e| e.to_string())?;
    let relative = absolute.strip_prefix(&repo).map_err(|e| e.to_string())?;
    let relative = if relative.as_os_str().is_empty() {
        Path::new(".")
    } else {
        relative
    };
    let revision = build::build_source_head(&repo).map_err(|e| e.to_string())?;
    let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
    let zip = temp.path().join("module.zip");
    build::write_repository_package(&repo, &revision, relative, &zip).map_err(|e| e.to_string())?;
    let (actual, content) =
        sinomo_runtime::module::declarative_package_identity(&zip).map_err(|e| e.to_string())?;
    if &actual != id || content != hash {
        return Err("installed files differ from the committed package".into());
    }
    build::remember_module_repository(
        &module_root(&SinomoDataDir::new(data)).join(id.as_str()),
        &repo,
        &revision,
        Some(relative),
    )
    .map_err(|e| e.to_string())
}

fn recover_local_package_sources(
    data: &SinomoDataDir,
    source: &Path,
    revision: &str,
    scratch: &Path,
) -> Result<(), CliError> {
    for state in sinomo_runtime::module::read_declarative_module_loader_states(&data.root())
        .map_err(invalid)?
    {
        let managed = module_root(data).join(state.module_id.as_str());
        if managed.exists() {
            continue;
        }
        let Some(path) = state
            .source
            .strip_prefix("local:")
            .map(Path::new)
            .filter(|path| path.is_absolute())
        else {
            continue;
        };
        let Ok(absolute) = fs::canonicalize(path) else {
            continue;
        };
        let Ok(relative) = absolute.strip_prefix(source) else {
            continue;
        };
        let relative = if relative.as_os_str().is_empty() {
            Path::new(".")
        } else {
            relative
        };
        let archive = scratch.join("installed-package.zip");
        for previous in build::package_revisions(source, revision, relative).map_err(invalid)? {
            if build::write_repository_package(source, &previous, relative, &archive).is_ok()
                && sinomo_runtime::module::declarative_package_identity(&archive).ok()
                    == Some((state.module_id.clone(), state.content_hash.clone()))
            {
                build::remember_module_repository(&managed, source, &previous, Some(relative))
                    .map_err(invalid)?;
                break;
            }
        }
    }
    Ok(())
}

fn prepare<'a>(
    source: &Path,
    rev: &str,
    targets: impl IntoIterator<Item = &'a Target>,
    scratch: &Path,
    repository_sources: &Path,
) -> Result<PathBuf, CliError> {
    let platforms = targets
        .into_iter()
        .map(|t| {
            t.platform()?
                .rust_target
                .ok_or_else(|| invalid(format!("Target {} has no Rust target triple.", t.id)))
        })
        .collect::<Result<BTreeSet<_>, _>>()?
        .into_iter()
        .collect::<Vec<_>>();
    let next = scratch.join("prepared");
    let prepared =
        build::prepare_deployment_source_at(source, rev, &next, &platforms).map_err(invalid)?;
    // Recovery can need this checkout to resolve abbreviated runtime revisions.
    let destination = repository_sources.join(&prepared);
    if !destination.exists() {
        if let Err(e) = fs::rename(&next, &destination)
            && !destination.exists()
        {
            return Err(invalid(e));
        }
    }
    let status = build::managed_source_status(&destination).map_err(invalid)?;
    if status.head.as_deref() != Some(&prepared) {
        return Err(invalid("Retained rollout source has changed."));
    }
    build::ensure_clean_git_worktree(&destination).map_err(invalid)?;
    build::validate_deployment_source(&destination).map_err(invalid)?;
    Ok(destination)
}

fn product_is_current(
    paths: &SelfRolloutPaths,
    source: &Path,
    commit: &str,
    nodes: &[Target],
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<bool, CliError> {
    use sinomo_runtime::rollout::load_rollout_coordinator_plan;
    if !nodes.iter().all(|node| {
        node.status
            .commit
            .as_deref()
            .and_then(|c| build::resolve_build_source_commit(source, c).ok())
            .as_deref()
            == Some(commit)
    }) {
        return Ok(false);
    }
    let Ok(plan) = load_rollout_coordinator_plan(paths, None) else {
        return Ok(false);
    };
    if !plan.complete() || plan.cancelled || plan.source_revision.as_deref() != Some(commit) {
        return Ok(false);
    }
    for node in nodes {
        let Some(saved) = plan.targets.iter().find(|s| s.node_id.as_str() == node.id) else {
            return Ok(false);
        };
        if node
            .status
            .cluster
            .as_ref()
            .is_none_or(|cluster| cluster.cluster_id != plan.cluster_id)
        {
            return Ok(false);
        }
        let Some(observed) = unavailable.read(&node.address, observations(node))? else {
            continue;
        };
        let active = observed.native_dylib.map_err(invalid)?;
        for module in &saved.manifest.native_dylib_modules {
            let id = ModuleId::new(&module.module_id)
                .or_else(|_| ModuleId::from_legacy_named(&module.module_id))
                .map_err(invalid)?;
            let hash = module
                .artifact
                .blake3
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>();
            if !active.iter().any(|a| {
                a.module_id == id && a.content_hash.strip_prefix("blake3:") == Some(hash.as_str())
            }) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn installation(target: &Target) -> Result<sinomo_runtime::rollout::RolloutInstallation, CliError> {
    send_rollout_object_rpc_value(
        &target.address,
        sinomo_runtime::rollout::ROLLOUT_INSTALLATION_ROUTE,
        sinomo_runtime::rollout::ROLLOUT_RPC_CATEGORY,
        &(),
        DAEMON_JOIN_TIMEOUT,
    )
}

fn desktops(
    targets: &[Target],
    source: &Path,
    scratch: &Path,
    inventory: &Inventory,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    let mut installed: BTreeMap<BuildTarget, Vec<&Target>> = BTreeMap::new();
    for t in targets {
        if inventory[&t.id].1.desktop && !unavailable.contains(&t.address) {
            installed.entry(t.platform()?).or_default().push(t);
        }
    }
    for (platform, nodes) in installed {
        let directory = scratch.join("desktop").join(platform.path_key());
        desktop::build_for_group(
            &RolloutOptions {
                repo: Some(source.to_owned()),
                ..Default::default()
            },
            ClusterBuildTargetGroup {
                target: platform.clone(),
                rollout_targets: nodes.iter().map(|node| node.address.clone()).collect(),
            },
            Some(directory.clone()),
        )?;
        let options = DesktopOptions {
            action: "stage".into(),
            directory: Some(directory),
            repo: Some(source.to_owned()),
            revision: None,
            target_os: platform.os,
            target_arch: platform.arch,
            targets: Vec::new(),
        };
        for node in nodes {
            let targets = match resolve_rollout_node_dispatch(&node.address)? {
                RolloutNodeDispatch::LocalMain(_) => vec![],
                _ => vec![node.id.clone()],
            };
            match desktop::run(DesktopOptions {
                targets,
                ..options.clone()
            }) {
                Ok(()) => {}
                Err(error) if unavailable.unsent(&node.address, &error) => continue,
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

pub(super) fn run(path: &Path) -> Result<(), CliError> {
    let source = build::rollout_repository_root(path).map_err(invalid)?;
    let data = SinomoDataDir::from_env_or_home()?;
    let paths = SelfRolloutPaths::new(&data.root());
    let repository_sources = paths.root.join("repository-sources");
    fs::create_dir_all(&repository_sources).map_err(invalid)?;
    let lock = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.root.join("repository.lock"))
        .map_err(invalid)?;
    fs2::FileExt::try_lock_exclusive(&lock)
        .map_err(|e| invalid(format!("Could not lock repository rollout: {e}")))?;
    // Publish the prepared checkout by renaming it within the same filesystem.
    let scratch = tempfile::Builder::new()
        .prefix(".tmp-")
        .tempdir_in(&repository_sources)
        .map_err(invalid)?;
    let revision = build::repository_input_revision(&source, &scratch.path().join("input"))
        .map_err(invalid)?;
    let plan = |managed: &Path, dir: &str| {
        ManagedFastForward::plan(managed, &source, &revision, &scratch.path().join(dir))
            .map_err(invalid)
    };
    let core = plan(&paths.source_repo, "core")?;
    let mut modules = Vec::new();
    recover_local_package_sources(&data, &source, &revision, scratch.path())?;
    for (id, managed) in build::BuildPaths::new(data.root())
        .known_module_repositories()
        .map_err(invalid)?
    {
        if let Some(p) = plan(&managed, id.as_str())? {
            modules.push((id, p));
        }
    }
    let mut unavailable = UnavailableRolloutTargets::default();
    let mut members = targets(&mut unavailable)?;
    println!("Repository {} at {revision}", source.display());
    let product_source = if let Some(core) = core {
        let prepared = prepare(
            &source,
            &revision,
            &members,
            scratch.path(),
            &repository_sources,
        )?;
        core.apply(&prepared).map_err(invalid)?;
        let commit = build::build_source_head(&prepared).map_err(invalid)?;
        let current = product_is_current(&paths, &prepared, &commit, &members, &mut unavailable)?;
        members.retain(|node| !unavailable.contains(&node.address));
        if members.is_empty() {
            return unavailable.require_all();
        }
        if current {
            recovery::verify_revision(
                members.iter().map(|t| &t.address),
                &prepared,
                &commit,
                &mut unavailable,
            )?;
        } else {
            rollout_cluster_via_build_service(
                RolloutOptions {
                    repo: Some(prepared.clone()),
                    targets: members.iter().map(|t| t.id.clone()).collect(),
                    ..Default::default()
                },
                &mut unavailable,
            )?;
        }
        Some(prepared)
    } else {
        None
    };
    let mut inventories = BTreeMap::new();
    {
        let build_paths = build::BuildPaths::new(data.root());
        let mut origins = BTreeMap::new();
        let mut hashes = BTreeSet::new();
        for node in &members {
            if unavailable.labels.contains(&node.id) || unavailable.contains(&node.address) {
                continue;
            }
            let Some(observed) = unavailable.read(&node.address, observations(node))? else {
                continue;
            };
            let Some(inventory) = unavailable.read(&node.address, installation(node))? else {
                continue;
            };
            let observed = native_installations(observed)?;
            for (id, state) in &observed {
                if !build_paths.managed_module_source(id).exists() {
                    let hash = match state {
                        InstalledNative::Active(hash) | InstalledNative::Cached(hash) => hash,
                    };
                    hashes.insert((id.clone(), hash.clone()));
                }
            }
            // A module initially installed from Git on another member carries
            // its reviewed baseline and package location on that member.
            for (id, origin) in &inventory.sources {
                if build::contains_source_revision(&source, &origin.revision, &revision)
                    .map_err(invalid)?
                    && !build_paths.managed_module_source(id).exists()
                {
                    if let Some(other) = origins.insert(id.clone(), origin.clone())
                        && other.package != origin.package
                    {
                        return Err(invalid(format!(
                            "Members disagree on the source package path for {id}"
                        )));
                    }
                }
            }
            inventories.insert(node.id.clone(), (observed, inventory));
        }
        members.retain(|node| inventories.contains_key(&node.id));
        if members.is_empty() {
            return unavailable.require_all();
        }
        if product_source.is_none() && source.join("Cargo.toml").is_file() {
            for (id, previous) in build::installed_native_build_sources(
                &build_paths,
                &hashes,
                &source,
                &revision,
                scratch.path(),
            )
            .map_err(invalid)?
            {
                origins
                    .entry(id)
                    .or_insert(sinomo_runtime::rollout::ModuleRepositoryOrigin {
                        revision: previous,
                        package: None,
                    });
            }
        }
        let selected: BTreeSet<_> = modules
            .iter()
            .map(|(id, _)| id)
            .chain(origins.keys())
            .collect();
        for (node, (_, inventory)) in &inventories {
            for (id, rev) in inventory
                .sources
                .iter()
                .map(|(id, r)| (id, &r.revision))
                .chain(inventory.deployed.iter())
            {
                if selected.contains(id)
                    && !build::contains_source_revision(&source, rev, &revision).map_err(invalid)?
                {
                    return Err(invalid(format!(
                        "Source for module {id} on {node} cannot fast-forward from {rev} to {revision}"
                    )));
                }
            }
        }
        for (id, origin) in origins {
            let managed = build_paths.managed_module_source(&id);
            build::remember_module_repository(
                &managed,
                &source,
                &origin.revision,
                origin.package.as_deref(),
            )
            .map_err(invalid)?;
            if let Some(p) = plan(&managed, id.as_str())? {
                modules.push((id, p));
            }
        }
        if product_source.is_none() && modules.is_empty() {
            return Err(invalid(format!(
                "{} at {revision} has no verified source for an installed module or managed Sinomo checkout. Use rollout init-source for Sinomo, module install for a package, or rollout module native-dylib for a native module.",
                source.display()
            )));
        }
    }
    if let Some(prepared) = &product_source {
        ship_native(
            prepared,
            optional_product_modules(prepared, &members, &inventories)?,
            &mut unavailable,
        )?;
    }
    if !modules.is_empty() {
        update_modules(
            &source,
            &revision,
            modules,
            &members,
            &inventories,
            product_source.as_deref(),
            scratch.path(),
            &repository_sources,
            &mut unavailable,
        )?;
    }
    if let Some(prepared) = product_source {
        desktops(
            &members,
            &prepared,
            scratch.path(),
            &inventories,
            &mut unavailable,
        )?;
    }
    Ok(())
}

type Inventory = BTreeMap<
    String,
    (
        BTreeMap<ModuleId, InstalledNative>,
        sinomo_runtime::rollout::RolloutInstallation,
    ),
>;

fn update_modules(
    source: &Path,
    revision: &str,
    modules: Vec<(ModuleId, ManagedFastForward)>,
    members: &[Target],
    inventories: &Inventory,
    product_source: Option<&Path>,
    scratch: &Path,
    repository_sources: &Path,
    unavailable: &mut UnavailableRolloutTargets,
) -> Result<(), CliError> {
    let mut native = ModuleTargets::new();
    let mut packages = BTreeMap::<ModuleId, (Vec<u8>, Vec<(&Target, String)>)>::new();
    for (id, plan) in &modules {
        if let Some(relative) = build::managed_package_path(plan.managed()).map_err(invalid)? {
            let file = scratch.join(format!("{id}.zip"));
            build::write_repository_package(source, revision, &relative, &file).map_err(invalid)?;
            if fs::metadata(&file).map_err(invalid)?.len()
                > sinomo_runtime::module::MAX_DECLARATIVE_ROLLOUT_BYTES as u64
            {
                return Err(invalid("module archive exceeds rollout limit"));
            }
            if build_package_id(&file)? != *id {
                return Err(invalid(format!(
                    "Package in {revision} no longer declares module {id}"
                )));
            }
            packages.insert(id.clone(), (fs::read(file).map_err(invalid)?, Vec::new()));
        }
    }
    for target in members {
        let (installed, inventory) = &inventories[&target.id];
        if !packages.is_empty() {
            for (id, payload) in &inventory.declarative {
                if let Some((_, destinations)) = packages.get_mut(id) {
                    destinations.push((target, payload.clone()));
                }
            }
        }
        for (id, _) in &modules {
            if !packages.contains_key(id)
                && let Some(mode) = installed.get(id)
            {
                native
                    .entry(id.clone())
                    .or_default()
                    .insert(target.id.clone(), mode.clone());
            }
        }
    }
    packages.retain(|_, (_, targets)| !targets.is_empty());
    if product_source.is_none() && native.is_empty() && packages.is_empty() {
        return Err(invalid(
            "No cluster member has a module from this repository installed.",
        ));
    }
    let prepared = if let Some(product) = product_source {
        Some(product.to_path_buf())
    } else if native.is_empty() {
        None
    } else {
        Some(prepare(
            source,
            revision,
            members
                .iter()
                .filter(|node| native.values().any(|n| n.contains_key(&node.id))),
            scratch,
            repository_sources,
        )?)
    };
    for (id, plan) in &modules {
        if packages.contains_key(id) || native.contains_key(id) {
            plan.apply(source).map_err(invalid)?;
        }
    }
    if let Some(prepared) = prepared {
        ship_native(&prepared, native, unavailable)?;
    }
    for (module, (archive, destinations)) in packages {
        for (target, expected_payload) in destinations {
            let request = sinomo_runtime::rollout::DeclarativeRolloutRequest {
                module: module.clone(),
                expected_payload,
                revision: revision.to_owned(),
                archive: archive.clone(),
            };
            let payload = match send_module_update(
                &target.address,
                sinomo_runtime::rollout::ROLLOUT_DECLARATIVE_ROUTE,
                request,
            ) {
                Ok(payload) => payload,
                Err(error) if unavailable.unsent(&target.address, &error) => continue,
                Err(error) => return Err(error),
            };
            println!("{}: updated module {module} to {payload}", target.id);
        }
    }
    Ok(())
}

fn build_package_id(path: &Path) -> Result<ModuleId, CliError> {
    sinomo_runtime::module::declarative_package_identity(path)
        .map(|(id, _)| id)
        .map_err(invalid)
}

use super::*;

const DFS_MAINTENANCE_TASK_COMPLETION_POLL_INTERVAL: Duration = Duration::from_secs(1);
const DFS_STORAGE_DIRTY_SETTLE_DELAY: Duration = Duration::from_secs(2);
const DFS_STORAGE_REFRESH_ERROR_RETRY_DELAY: Duration = Duration::from_secs(30);
const DFS_REMOTE_PLACEMENT_STARTUP_RECONCILE_INTERVAL: Duration = Duration::from_secs(2);
const DFS_REMOTE_PLACEMENT_STARTUP_RECONCILE_WINDOW: Duration = Duration::from_secs(60);

pub(crate) fn mount_dfs_runtime_tasks(
    context: &sinomo_module::ComponentContext,
    scope: &mut sinomo_module::ComponentScope,
    paths: DfsRuntimePaths,
    runtime: tokio::runtime::Handle,
    host_event_receivers: Vec<sinomo_module::ComponentEventReceiver>,
) -> Result<(), sinomo_module::ComponentError> {
    let cluster_paths = ClusterPaths::new(context.data_dir());
    let state =
        sinomo_core::cluster::read_cluster_state_without_kv(&cluster_paths).map_err(|error| {
            sinomo_module::ComponentError::Component {
                component_id: crate::SINOMO_DFS_MODULE_LEGACY_ID.to_string(),
                detail: error.to_string(),
            }
        })?;
    let startup_cluster_id = state.cluster_id.clone();
    let startup_node_id = state.local_node_id.clone();
    let reactor = Arc::new(tokio::sync::Mutex::new(Some(
        DaemonDefaultDfsReconciliationReactor::new_on_runtime(
            &cluster_paths,
            &startup_node_id,
            &runtime,
        )
        .map_err(|error| sinomo_module::ComponentError::Component {
            component_id: crate::SINOMO_DFS_MODULE_LEGACY_ID.to_string(),
            detail: error.to_string(),
        })?,
    )));
    let (prepared_tx, prepared_rx) = tokio::sync::watch::channel(false);

    let prepare_paths = paths.clone();
    let prepare_runtime = runtime.clone();
    let prepare_reactor = Arc::clone(&reactor);
    let prepare_cluster_id = startup_cluster_id.clone();
    let prepare_node_id = startup_node_id.clone();
    let prepare_cluster_paths = cluster_paths.clone();
    scope.on_host_prepare(move || {
        let paths = prepare_paths.clone();
        let runtime = prepare_runtime.clone();
        let reactor = Arc::clone(&prepare_reactor);
        let cluster_id = prepare_cluster_id.clone();
        let node_id = prepare_node_id.clone();
        let cluster_paths = prepare_cluster_paths.clone();
        let prepared_tx = prepared_tx.clone();
        async move {
            let settled_solo =
                sinomo_core::cluster::read_cluster_state_without_kv_cached_shared(&cluster_paths)
                    .map(|state| sinomo_core::network::cluster_is_settled_solo(&state))
                    .map_err(|error| error.to_string())?;
            if settled_solo {
                let mut reactor = reactor.lock().await;
                let reactor = reactor
                    .as_mut()
                    .ok_or_else(|| "DFS startup reactor is unavailable".to_string())?;
                match reactor
                    .reconcile_startup_until_idle_async(
                        &paths,
                        &DfsRuntimeOptions,
                        &cluster_id,
                        &node_id,
                        &runtime,
                    )
                    .await
                {
                    Ok(()) => {}
                    Err(DfsRuntimeError::StoragePreparationPending { root, processed_records }) => {
                        // This edge prepares orchestration, not physical storage.
                        // Keep the SAME unfinished reactor generation for its
                        // normal source-change/backoff path after host preparation.
                        // Cold opens still require the actual provider's Ready;
                        // no lifecycle generation has been completed here.
                        tracing::debug!(target: "sinomo.dfs.reconciliation",
                            root = %root.display(), processed_records,
                            "DFS eager startup storage preparation deferred to its retained reactor");
                    }
                    Err(error) => return Err(error.to_string()),
                }
            }
            schedule_daemon_dfs_startup_reconciliation(&paths)
                .map_err(|error| error.to_string())?;
            let _ = prepared_tx.send(true);
            Ok(())
        }
    });

    let shutdown = scope.shutdown_receiver();
    let reconciliation_task = runtime.spawn(run_component_reconciliation(
        reactor,
        paths.clone(),
        startup_cluster_id,
        startup_node_id,
        runtime.clone(),
        prepared_rx.clone(),
        shutdown.clone(),
    ));
    scope.own_task("default DFS reconciliation", reconciliation_task);

    let node_resources = context.node_resources().unwrap_or_default();
    scope.own_task(
        "DFS storage environment",
        runtime.spawn(run_component_storage_environment(
            paths.clone(),
            runtime.clone(),
            node_resources.clone(),
            prepared_rx.clone(),
            shutdown.clone(),
        )),
    );
    scope.own_task(
        "DFS remote placement observations",
        runtime.spawn(run_component_remote_placement_observation(
            paths.clone(),
            prepared_rx.clone(),
            shutdown.clone(),
        )),
    );
    let route_subscription = sinomo_core::network::__connectivity_store::subscribe_local_cluster_connectivity_routing_generation(
        &cluster_paths,
    );
    scope.own_task(
        "DFS metadata route generation",
        runtime.spawn(run_component_route_generation_watch(
            paths.clone(),
            runtime.clone(),
            route_subscription,
            prepared_rx.clone(),
            shutdown.clone(),
        )),
    );
    scope.own_task(
        "DFS maintenance",
        runtime.clone().spawn(run_component_maintenance(
            paths.clone(),
            runtime.clone(),
            node_resources,
            prepared_rx,
            shutdown.clone(),
        )),
    );
    for (index, receiver) in host_event_receivers.into_iter().enumerate() {
        scope.own_task(
            format!("DFS host event {index}"),
            runtime.spawn(run_component_host_events(
                paths.clone(),
                runtime.clone(),
                receiver,
                shutdown.clone(),
            )),
        );
    }
    let shutdown_paths = paths;
    scope.defer(move || {
        if let Err(error) = evict_daemon_dfs_message_service_cache_on_shutdown(&shutdown_paths) {
            tracing::warn!(%error, "failed to evict DFS resident cache during component shutdown");
        }
    });
    Ok(())
}

async fn run_component_host_events(
    paths: DfsRuntimePaths,
    runtime: tokio::runtime::Handle,
    mut receiver: sinomo_module::ComponentEventReceiver,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
            event = receiver.recv() => {
                let Ok(event) = event else {
                    continue;
                };
                match event.envelope.kind.as_str() {
                    sinomo_module::COMPONENT_HOST_CLUSTER_CONTROL_CHANGED_EVENT_KIND => {
                        if let Ok(data_dir)=paths.data_dir() {
                            if let Ok(actor)=crate::source_adoption::actor_for_root(&data_dir.root()) {actor.wake_reconciliation();}
                        }
                        if let Err(error) = request_daemon_dfs_maintenance_reconciliation(&paths) {
                            tracing::warn!(%error, "DFS could not observe host cluster-control change");
                        }
                        notify_daemon_dfs_maintenance_work_for_paths(&paths);
                        let _ = schedule_daemon_dfs_metadata_publish_on_runtime(
                            &paths,
                            &runtime,
                            None,
                        );
                    }
                    sinomo_module::COMPONENT_HOST_CONNECTIVITY_CHANGED_EVENT_KIND => {
                        if let Ok(data_dir)=paths.data_dir() {
                            if let Ok(actor)=crate::source_adoption::actor_for_root(&data_dir.root()) {actor.wake_reconciliation();}
                        }
                        notify_daemon_dfs_maintenance_work_for_paths(&paths);
                        let _ = notify_daemon_dfs_metadata_publish_route_generation_on_runtime(
                            &paths,
                            &runtime,
                        );
                    }
                    _ => {}
                }
            }
        }
    }
}

async fn wait_until_prepared(
    prepared: &mut tokio::sync::watch::Receiver<bool>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    loop {
        if *shutdown.borrow() {
            return false;
        }
        if *prepared.borrow() {
            return true;
        }
        tokio::select! {
            changed = prepared.changed() => {
                if changed.is_err() {
                    return false;
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return false;
                }
            }
        }
    }
}

async fn run_component_reconciliation(
    reactor: Arc<tokio::sync::Mutex<Option<DaemonDefaultDfsReconciliationReactor>>>,
    paths: DfsRuntimePaths,
    cluster_id: sinomo_core::Id,
    node_id: NodeId,
    runtime: tokio::runtime::Handle,
    mut prepared: tokio::sync::watch::Receiver<bool>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    if !wait_until_prepared(&mut prepared, &mut shutdown).await {
        return;
    }
    let Some(reactor) = reactor.lock().await.take() else {
        return;
    };
    run_daemon_default_dfs_reconciliation_reactor(
        reactor,
        paths,
        DfsRuntimeOptions,
        cluster_id,
        node_id,
        runtime,
        shutdown,
    )
    .await;
}

async fn run_component_storage_environment(
    paths: DfsRuntimePaths,
    runtime: tokio::runtime::Handle,
    mut node_resources: sinomo_device::NodeResourceMonitor,
    mut prepared: tokio::sync::watch::Receiver<bool>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    if !wait_until_prepared(&mut prepared, &mut shutdown).await {
        return;
    }
    let Ok(data_dir) = paths.data_dir() else {
        return;
    };
    let mut current_resources = node_resources.take_latest();
    let notify = daemon_dfs_storage_environment_notify(&data_dir);
    let mut sampled_generation = 0;
    let mut sample_storage = true;
    loop {
        if *shutdown.borrow() {
            return;
        }
        if !sample_storage
            && daemon_dfs_storage_environment_dirty_generation(&data_dir) != sampled_generation
        {
            tokio::time::sleep(DFS_STORAGE_DIRTY_SETTLE_DELAY).await;
            sample_storage = true;
            continue;
        }
        let observed_generation =
            sample_storage.then(|| daemon_dfs_storage_environment_dirty_generation(&data_dir));
        let refresh_failed = match refresh_daemon_dfs_storage_environment_with_resources_on_runtime(
            &paths,
            &runtime,
            current_resources,
            sample_storage,
        )
        .await
        {
            Ok(_) => {
                if let Some(generation) = observed_generation {
                    sampled_generation = generation;
                    sample_storage = false;
                }
                false
            }
            Err(error) => {
                tracing::warn!(target: "sinomo.dfs.placement", %error, "DFS storage environment refresh failed");
                true
            }
        };
        if daemon_dfs_storage_environment_dirty_generation(&data_dir) != sampled_generation {
            tokio::time::sleep(DFS_STORAGE_DIRTY_SETTLE_DELAY).await;
            sample_storage = true;
            continue;
        }
        tokio::select! {
            _ = async {
                if refresh_failed {
                    tokio::time::sleep(DFS_STORAGE_REFRESH_ERROR_RETRY_DELAY).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
            _ = notify.notified() => {}
            resources = node_resources.changed() => current_resources = resources,
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

async fn run_component_remote_placement_observation(
    paths: DfsRuntimePaths,
    mut prepared: tokio::sync::watch::Receiver<bool>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    if !wait_until_prepared(&mut prepared, &mut shutdown).await {
        return;
    }
    let _subscription = match subscribe_daemon_dfs_remote_placement_observation(&paths) {
        Ok(subscription) => subscription,
        Err(error) => {
            tracing::warn!(target: "sinomo.dfs.placement", %error, "DFS remote placement subscription failed");
            None
        }
    };
    let reconcile_deadline = Instant::now() + DFS_REMOTE_PLACEMENT_STARTUP_RECONCILE_WINDOW;
    while let Some(remaining) = reconcile_deadline.checked_duration_since(Instant::now()) {
        tokio::select! {
            _ = tokio::time::sleep(
                DFS_REMOTE_PLACEMENT_STARTUP_RECONCILE_INTERVAL.min(remaining)
            ) => {
                if let Err(error) = refresh_daemon_dfs_remote_placement_observation(&paths) {
                    tracing::warn!(target: "sinomo.dfs.placement", %error, "DFS remote placement startup reconciliation failed");
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

async fn run_component_route_generation_watch(
    paths: DfsRuntimePaths,
    runtime: tokio::runtime::Handle,
    mut subscription: sinomo_core::network::__connectivity_store::LocalClusterConnectivityRoutingGenerationSubscription,
    mut prepared: tokio::sync::watch::Receiver<bool>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    if !wait_until_prepared(&mut prepared, &mut shutdown).await {
        return;
    }
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
            generation = subscription.changed() => {
                // A reachability change can release repairs parked on an
                // unreachable target; the executor never probes for it.
                if let Ok(data_dir) = paths.data_dir() {
                    crate::repair_executor::repair_executor_reachability_changed(&data_dir.root());
                }
                match notify_daemon_dfs_metadata_publish_route_generation_on_runtime(&paths, &runtime) {
                    Ok(0) => {}
                    Ok(lanes) => tracing::debug!(generation, lanes, "DFS metadata lanes observed route generation"),
                    Err(error) => tracing::warn!(generation, %error, "DFS metadata lanes could not observe route generation"),
                }
            }
        }
    }
}

fn pending_work_requires_local_recovery(work: &DaemonDfsPendingMaintenanceWork) -> bool {
    work.pending_write_count > 0
        || work.pending_namespace_job_count > 0
        || work.pending_local_membership_handoff_count > 0
        || work.completed_local_primary_handoff_rebind_count > 0
        || work.mounted_mutation_recoverable_exact_count > 0
        || work.mounted_mutation_recoverable_full_count > 0
}

fn resource_adjusted_decision(
    resources: sinomo_device::NodeResourceSnapshot,
    work: Option<&DaemonDfsPendingMaintenanceWork>,
    mut decision: crate::DfsMaintenanceProbeDecision,
) -> crate::DfsMaintenanceProbeDecision {
    if daemon_dfs_background_network_work_deferred(resources)
        && work.is_some_and(|work| !pending_work_requires_local_recovery(work))
    {
        decision.trigger_maintenance = false;
        decision.next_probe_at = None;
    }
    decision
}

/// A consumed wake is not completion of the requested local reconciliation:
/// a probe that finds the request still retained runs a tick for it.
pub(super) fn retain_requested_reconciliation(
    paths: &DfsRuntimePaths,
    mut decision: crate::DfsMaintenanceProbeDecision,
) -> crate::DfsMaintenanceProbeDecision {
    if daemon_dfs_maintenance_reconciliation_generation(paths).is_some() {
        decision.trigger_maintenance = true;
    }
    decision
}

/// Work whose last attempt failed is not actionable at once: it is due again
/// on the doubling failure fallback (5 s, doubling to the network's liveness
/// interval, no cap). A placement page that records its error rewrites its job
/// record, which asks for a probe; the fallback, not that request, lets a page
/// retry the job, so a failing job cannot wake itself into a loop. The
/// fallback is the job's own: a tick that runs for other work neither retries
/// the job nor moves its fallback. Work with no such failure ends the doubling.
fn pace_failed_maintenance_work(
    work: &crate::DfsPendingMaintenanceWork,
    retry: &mut crate::DfsMaintenanceFailureRetry,
    retry_at: &mut Option<Instant>,
) {
    if work.failed_placement_reconciliation_count == 0 {
        *retry_at = None;
        retry.succeeded();
    } else if retry_at.is_none() {
        *retry_at = Some(retry.after_failure(Instant::now()));
    }
}

/// Probe the node's reactive maintenance work: a bounded read of the
/// retained authority projection and the node's local queues, never of
/// metadata or content. A probe request made before it runs is served by it.
async fn probe_daemon_dfs_maintenance_work(
    paths: &DfsRuntimePaths,
    runtime: &tokio::runtime::Handle,
    requests: &tokio::sync::Notify,
    requested: &mut bool,
    #[cfg_attr(not(test), allow(unused_variables))] data_root: &std::path::Path,
) -> Option<DaemonDfsPendingMaintenanceWork> {
    use futures_util::FutureExt as _;
    *requested |= requests.notified().now_or_never().is_some();
    #[cfg(test)]
    crate::maintenance::phase_runs::record(data_root, crate::maintenance::phase_runs::PROBE);
    let probe_paths = paths.clone();
    let probe_runtime = runtime.clone();
    match tokio::task::spawn_blocking(move || {
        daemon_dfs_pending_reactive_maintenance_work_on_runtime(&probe_paths, &probe_runtime)
    })
    .await
    {
        Ok(Ok(work)) => {
            // A blocked mounted-mutation marker waits for its lease's
            // release; a lease no thread waits on fails the probe, whose
            // fallback probes again.
            let Ok(data_dir) = paths.data_dir() else {
                return None;
            };
            report_daemon_dfs_mounted_mutation_repairs(
                &data_dir,
                work.mounted_mutation_awaiting_repair_count,
            )
            .await;
            watch_daemon_dfs_mounted_mutation_leases(
                &data_dir,
                &work.mounted_mutation_blocking_leases,
            )
            .then_some(work)
        }
        Ok(Err(error)) => {
            tracing::warn!(%error, "DFS maintenance probe failed");
            None
        }
        Err(error) => {
            tracing::warn!(%error, "DFS maintenance probe task failed");
            None
        }
    }
}

pub(super) async fn run_component_maintenance(
    paths: DfsRuntimePaths,
    runtime: tokio::runtime::Handle,
    mut node_resources: sinomo_device::NodeResourceMonitor,
    mut prepared: tokio::sync::watch::Receiver<bool>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    if !wait_until_prepared(&mut prepared, &mut shutdown).await {
        return;
    }
    let cluster_paths = match paths.data_dir() {
        Ok(data_dir) => ClusterPaths::new(&data_dir),
        Err(error) => {
            tracing::warn!(%error, "DFS maintenance has no data directory");
            return;
        }
    };
    let cluster_state = sinomo_core::cluster::read_cluster_state_without_kv(&cluster_paths).ok();
    let phase = cluster_state
        .as_ref()
        .map(crate::dfs_maintenance_member_phase)
        .unwrap_or(Duration::ZERO);
    let started = Instant::now();
    let not_before = started
        .checked_add(crate::dfs_initial_maintenance_delay(phase, true))
        .unwrap_or(started);
    // The node's startup probe runs once its phase has passed, unless an
    // event asks for a probe first. Otherwise only events run probes and
    // ticks, and a requested tick runs at once.
    let mut next_probe = Some(not_before);
    // An event asked for a pass whose phases all run after it. A tick that
    // resumes an unfinished pass runs only the phases after its checkpoint,
    // so the request stays until a tick starts a fresh pass.
    let mut pass_requested = false;
    // The current pass made progress and continues at once.
    let mut continue_pass = false;
    // The fallback re-run of a failed tick or probe: when it runs, and
    // whether it runs a tick. Its delay doubles per consecutive failure.
    let mut failure_retry = crate::DfsMaintenanceFailureRetry::default();
    let mut failure_retry_at = None::<(Instant, bool)>;
    // The failure fallback of placement work whose last page failed.
    let mut placement_failure_retry = crate::DfsMaintenanceFailureRetry::default();
    let mut placement_retry_at = None::<Instant>;
    // An executor turn that yielded to foreground work retries at this time.
    let mut repair_retry_at = None::<Instant>;
    // A wake that concerns only the repair executor runs only its pass.
    let mut executor_requested = false;
    // A requested jobs turn runs only the namespace jobs pass.
    let mut jobs_requested = false;
    // A refused stage that is due again runs only the lanes' write phase. A
    // writes turn that yielded to foreground work runs again at this time,
    // or on the release of the admission it gave way to.
    let mut writes_requested = false;
    let mut writes_retry_at = None::<Instant>;
    let mut resources = node_resources.take_latest();
    let data_dir = paths.data_dir().expect("validated data root");
    let (notify, probe_requests) = match daemon_dfs_maintenance_notify(&data_dir)
        .and_then(|notify| Ok((notify, daemon_dfs_maintenance_probe_notify(&data_dir)?)))
    {
        Ok(notifies) => notifies,
        Err(error) => {
            tracing::warn!(%error, "DFS maintenance has no registered runtime host");
            return;
        }
    };
    // Every executor wake reaches this loop on its own edge and runs only the
    // executor's pass; the executor's pending flag says whether that pass
    // still has work. Its first pass follows the first observation of this
    // node's primary assignments.
    let data_root = data_dir.root();
    let executor_notify = Arc::new(tokio::sync::Notify::new());
    let executor_wake = Arc::clone(&executor_notify);
    let _repair_executor_wake = crate::repair_executor::register_repair_executor_wake(
        &data_root,
        cluster_state.as_ref().map(|state| &state.local_node_id),
        move || {
            executor_wake.notify_one();
        },
    );
    // A jobs turn's request reaches this loop on its own edge, as an
    // executor wake does, and runs only the jobs pass over the shards it
    // names (see `maintenance/job_triggers.rs`).
    let jobs_notify = Arc::new(tokio::sync::Notify::new());
    let jobs_wake = Arc::clone(&jobs_notify);
    let _jobs_turn_wake =
        crate::maintenance::job_triggers::register_jobs_turn_wake(&data_root, move || {
            jobs_wake.notify_one();
        });
    // A parked job step's re-send timer: a fallback, never a network
    // deadline (see `maintenance/phase_resends.rs`). A park that moves the
    // timer earlier wakes the loop to take it.
    let resends_notify = Arc::new(tokio::sync::Notify::new());
    let resends_wake = Arc::clone(&resends_notify);
    let _phase_resend_wake =
        crate::maintenance::phase_resends::register_timer_wake(&data_root, move || {
            resends_wake.notify_one();
        });
    let writes_notify = Arc::new(tokio::sync::Notify::new());
    let writes_wake = Arc::clone(&writes_notify);
    let _writes_turn_wake =
        crate::maintenance::stage_wakes::register_writes_turn_wake(&data_root, move || {
            writes_wake.notify_one();
        });
    // The executor timer value that already fired, with the executor's pass
    // count then. It stays consumed until a pass publishes the executor's
    // work again, so a turn that ran no pass, because it was held, found no
    // tables or yielded, cannot fire it again at once.
    let mut fired_executor_timer = None::<(u64, u64)>;

    loop {
        if *shutdown.borrow() {
            return;
        }
        #[cfg(test)]
        crate::maintenance::phase_runs::record(
            &data_root,
            crate::maintenance::phase_runs::MAINTENANCE_LOOP_ITERATION,
        );
        let now = Instant::now();
        let due = if pass_requested || continue_pass {
            Some(Duration::ZERO)
        } else {
            next_probe
                .into_iter()
                .chain(failure_retry_at.map(|(at, _)| at))
                .chain(placement_retry_at)
                .min()
                .map(|at| at.saturating_duration_since(now))
        };
        // While background network work is deferred the executor runs no
        // turn: its wakes, retry and timer wait for the resource change,
        // which requests a turn.
        let executor_deferred = daemon_dfs_background_network_work_deferred(resources);
        // The repair executor's single backoff timer: a re-send time, never a
        // network deadline.
        let executor_due_at = crate::repair_executor::repair_executor_work(&data_root)
            .next_due_unix_nanos
            .filter(|due_unix_nanos| {
                fired_executor_timer.is_none_or(|(fired, passes)| {
                    fired != *due_unix_nanos
                        || passes != crate::repair_executor::repair_executor_pass_count(&data_root)
                })
            })
            .map(|due_unix_nanos| {
                let at = now
                    .checked_add(Duration::from_nanos(
                        due_unix_nanos.saturating_sub(daemon_dfs_now_unix_nanos()),
                    ))
                    .unwrap_or(now);
                (due_unix_nanos, at)
            });
        let executor_wait = if executor_deferred {
            None
        } else if executor_requested {
            Some(Duration::ZERO)
        } else {
            repair_retry_at
                .into_iter()
                .chain(executor_due_at.map(|(_, at)| at))
                .min()
                .map(|at| at.saturating_duration_since(now))
        };
        let due = match executor_wait {
            Some(wait) => Some(due.map_or(wait, |due| due.min(wait))),
            None => due,
        };
        // A refused stage's re-send timer: a fallback, never a network
        // deadline. A turn that yielded waits for its own retry time instead.
        let writes_wait = if executor_deferred {
            None
        } else if writes_requested {
            Some(Duration::ZERO)
        } else {
            writes_retry_at
                .or_else(|| crate::maintenance::stage_wakes::next_due(&data_root))
                .map(|at| at.saturating_duration_since(now))
        };
        let due = match writes_wait {
            Some(wait) => Some(due.map_or(wait, |due| due.min(wait))),
            None => due,
        };
        let due = match crate::maintenance::phase_resends::next_due(&data_root)
            .map(|at| at.saturating_duration_since(now))
        {
            Some(wait) => Some(due.map_or(wait, |due| due.min(wait))),
            None => due,
        };
        // Biased: a maintenance request is taken before an executor wake or
        // timer that is ready at the same time. Its full tick serves executor
        // work too, and executor work it leaves runs as the executor's turn
        // right after it; an executor-only turn ahead of it, such as the
        // startup pass ahead of startup reconciliation, only delays it.
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
            _ = notify.notified() => {
                if daemon_dfs_background_network_work_deferred(resources) {
                    // The probe decides whether the work needs local recovery.
                    next_probe = Some(Instant::now());
                } else {
                    pass_requested = true;
                }
            }
            _ = probe_requests.notified() => {
                next_probe = Some(Instant::now());
            }
            _ = executor_notify.notified() => {
                executor_requested = true;
            }
            _ = jobs_notify.notified() => {
                jobs_requested = true;
            }
            _ = writes_notify.notified() => {
                writes_requested = true;
                writes_retry_at = None;
            }
            _ = resends_notify.notified() => {}
            updated = node_resources.changed() => {
                resources = updated;
                if !daemon_dfs_background_network_work_deferred(resources) {
                    next_probe = Some(Instant::now());
                    // Sends the executor held back while network work was
                    // deferred are due again.
                    executor_requested = true;
                }
            }
            _ = async {
                match due {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }

        if let Some((at, rerun_tick)) = failure_retry_at
            && Instant::now() >= at
        {
            failure_retry_at = None;
            if rerun_tick {
                pass_requested = true;
            } else {
                next_probe = Some(Instant::now());
            }
        }
        // Parked job steps whose re-send timer fired run again first in the
        // next pass, which sends their requests again.
        let resent = crate::maintenance::phase_resends::take_due(&data_root, Instant::now());
        if !resent.is_empty() {
            for owner in &resent {
                crate::read_handoff::resume(&data_root, owner);
            }
            pass_requested = true;
        }
        if let Some(at) = placement_retry_at
            && Instant::now() >= at
        {
            // The next page may retry the job whose last page failed.
            placement_retry_at = None;
            crate::maintenance::failed_placement_retry_due(&data_root);
            pass_requested = true;
        }

        if !(pass_requested || continue_pass)
            && crate::dfs_maintenance_probe_is_due(Instant::now(), next_probe)
        {
            match probe_daemon_dfs_maintenance_work(
                &paths,
                &runtime,
                &probe_requests,
                &mut false,
                &data_root,
            )
            .await
            {
                Some(work) => {
                    let decision = retain_requested_reconciliation(
                        &paths,
                        resource_adjusted_decision(
                            resources,
                            Some(&work),
                            crate::dfs_maintenance_probe_decision(
                                Instant::now(),
                                daemon_dfs_now_unix_nanos(),
                                &work,
                            ),
                        ),
                    );
                    pass_requested = decision.trigger_maintenance;
                    next_probe = decision.next_probe_at;
                    if failure_retry_at.is_some_and(|(_, rerun_tick)| !rerun_tick) {
                        failure_retry_at = None;
                    }
                    if failure_retry_at.is_none() {
                        failure_retry.succeeded();
                    }
                    pace_failed_maintenance_work(
                        &work,
                        &mut placement_failure_retry,
                        &mut placement_retry_at,
                    );
                }
                None => {
                    next_probe = None;
                    if failure_retry_at.is_none() {
                        failure_retry_at =
                            Some((failure_retry.after_failure(Instant::now()), false));
                    }
                }
            }
        }

        if !daemon_dfs_background_network_work_deferred(resources) {
            if repair_retry_at.is_some_and(|at| Instant::now() >= at) {
                repair_retry_at = None;
                executor_requested = true;
            }
            match writes_retry_at {
                Some(at) if Instant::now() >= at => {
                    writes_retry_at = None;
                    writes_requested = true;
                }
                Some(_) => {}
                None => {
                    if crate::maintenance::stage_wakes::has_due(&data_root, Instant::now()) {
                        writes_requested = true;
                    }
                }
            }
            if let Some((due_unix_nanos, at)) = executor_due_at
                && Instant::now() >= at
            {
                tracing::trace!(target: "sinomo.dfs.perf", stage = "dfs.repair.executor.wake",
                    data_root = %data_root.display(), source = "backoff_timer", "repair executor wake");
                crate::repair_executor::repair_executor_timer_fired(&data_root);
                fired_executor_timer = Some((
                    due_unix_nanos,
                    crate::repair_executor::repair_executor_pass_count(&data_root),
                ));
                executor_requested = true;
            }
        }
        if pass_requested || continue_pass {
            // One tick at a time. Wakes that arrive while it runs coalesce
            // into one follow-up pass; this tick supersedes a pending
            // fallback.
            if !daemon_dfs_maintenance_pass_unfinished(&data_dir) {
                pass_requested = false;
            }
            continue_pass = false;
            failure_retry_at = None;
            #[cfg(test)]
            let _launch = crate::maintenance::phase_runs::record_launch(
                &data_root,
                crate::maintenance::phase_runs::FULL_TICK_LAUNCH,
            );
            #[cfg(test)]
            crate::maintenance::phase_runs::full_tick_released(&data_root).await;
            let outcome = run_daemon_dfs_maintenance_tick_in_blocking_task(
                paths.clone(),
                runtime.clone(),
                resources,
                shutdown.clone(),
            )
            .await;
            #[cfg(test)]
            crate::maintenance::phase_runs::record(
                &data_root,
                crate::maintenance::phase_runs::FULL_TICK_COMPLETION,
            );
            #[cfg(test)]
            if matches!(
                &outcome,
                Ok(DaemonDfsMaintenanceTickOutcome::Completed {
                    reached_limit: false
                })
            ) {
                crate::maintenance::phase_runs::record(
                    &data_root,
                    crate::maintenance::phase_runs::PASS_END,
                );
                crate::maintenance::phase_runs::after_pass_end_released(&data_root).await;
            }
            let completed = Instant::now();
            match outcome {
                Ok(DaemonDfsMaintenanceTickOutcome::Deferred) => {
                    // The tick gave way to foreground work, whose admission
                    // release asks for a probe, or it could not run its
                    // phases: either way its fallback stands behind it.
                    pass_requested = false;
                    failure_retry_at = Some((failure_retry.after_failure(completed), true));
                }
                Ok(outcome) => {
                    failure_retry.succeeded();
                    // Executor work this tick's own executor phase left is the
                    // executor's next turn, not another full tick.
                    if crate::repair_executor::repair_executor_work(&data_root).due {
                        executor_requested = true;
                    }
                    // A probe request that arrived while the tick ran is an
                    // event of its own: the probe after the tick decides it as
                    // any probe does and runs the work it finds. Only work
                    // still pending without such an event waits for its own.
                    let mut requested_during_tick = false;
                    match probe_daemon_dfs_maintenance_work(
                        &paths,
                        &runtime,
                        &probe_requests,
                        &mut requested_during_tick,
                        &data_root,
                    )
                    .await
                    {
                        Some(work) => {
                            let decision = resource_adjusted_decision(
                                resources,
                                Some(&work),
                                crate::dfs_maintenance_completion_decision(
                                    outcome,
                                    completed,
                                    daemon_dfs_now_unix_nanos(),
                                    &work,
                                    daemon_dfs_maintenance_reconciliation_generation(&paths)
                                        .is_some(),
                                ),
                            );
                            continue_pass = decision.trigger_maintenance;
                            next_probe = decision.next_probe_at;
                            if requested_during_tick && !continue_pass {
                                let decision = retain_requested_reconciliation(
                                    &paths,
                                    resource_adjusted_decision(
                                        resources,
                                        Some(&work),
                                        crate::dfs_maintenance_probe_decision(
                                            Instant::now(),
                                            daemon_dfs_now_unix_nanos(),
                                            &work,
                                        ),
                                    ),
                                );
                                pass_requested = decision.trigger_maintenance;
                                next_probe = decision.next_probe_at;
                            }
                            pace_failed_maintenance_work(
                                &work,
                                &mut placement_failure_retry,
                                &mut placement_retry_at,
                            );
                        }
                        None if outcome == DaemonDfsMaintenanceTickOutcome::Continued => {
                            continue_pass = true;
                        }
                        None => {
                            next_probe = None;
                            failure_retry_at =
                                Some((failure_retry.after_failure(Instant::now()), false));
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "DFS maintenance tick failed");
                    pass_requested = false;
                    failure_retry_at = Some((failure_retry.after_failure(completed), true));
                }
            }
        }

        // A wake that concerns only the executor runs only its pass, once no
        // full tick ran its executor phase first. A wake an earlier pass
        // already served leaves no pending work and runs nothing.
        if executor_requested
            && !*shutdown.borrow()
            && !daemon_dfs_background_network_work_deferred(resources)
        {
            executor_requested = false;
            if crate::repair_executor::repair_executor_work(&data_root).due {
                #[cfg(test)]
                let _launch = crate::maintenance::phase_runs::record_launch(
                    &data_root,
                    crate::maintenance::phase_runs::EXECUTOR_TURN_LAUNCH,
                );
                let outcome = run_daemon_dfs_repair_executor_turn_in_blocking_task(
                    paths.clone(),
                    runtime.clone(),
                    resources,
                    shutdown.clone(),
                )
                .await;
                match outcome {
                    // A pass that stopped at its bound with progress continues
                    // in the same wake.
                    Ok(DaemonDfsMaintenanceTickOutcome::Completed { reached_limit }) => {
                        executor_requested = reached_limit;
                    }
                    // Foreground work took admission first: a bounded re-send
                    // timer, never a network deadline.
                    Ok(DaemonDfsMaintenanceTickOutcome::Deferred)
                    | Ok(DaemonDfsMaintenanceTickOutcome::Continued) => {
                        repair_retry_at = Instant::now()
                            .checked_add(DFS_MAINTENANCE_TASK_COMPLETION_POLL_INTERVAL);
                    }
                    Err(error) => {
                        tracing::warn!(%error, "DFS repair executor turn failed");
                        repair_retry_at = Instant::now()
                            .checked_add(DFS_MAINTENANCE_TASK_COMPLETION_POLL_INTERVAL);
                    }
                }
            }
        }

        // A requested jobs turn runs once no full tick ran first; one held
        // back while network work is deferred runs on the resource change.
        if jobs_requested
            && !*shutdown.borrow()
            && !daemon_dfs_background_network_work_deferred(resources)
        {
            jobs_requested = false;
            if crate::maintenance::job_triggers::jobs_turn_requested(&data_root) {
                #[cfg(test)]
                let _launch = crate::maintenance::phase_runs::record_launch(
                    &data_root,
                    crate::maintenance::phase_runs::JOBS_TURN_LAUNCH,
                );
                // A turn that leaves its request asks for the next one
                // itself: on the admission release that cut it short, at
                // once at its bound, or when the remote phase it stopped at
                // completes.
                if let Err(error) = run_daemon_dfs_namespace_jobs_turn_in_blocking_task(
                    paths.clone(),
                    runtime.clone(),
                    resources,
                    shutdown.clone(),
                )
                .await
                {
                    tracing::warn!(%error, "DFS namespace jobs turn failed");
                }
            }
        }

        // A refused stage that is due again runs the lanes' write phase, once
        // no full tick ran it first.
        if writes_requested
            && !*shutdown.borrow()
            && !daemon_dfs_background_network_work_deferred(resources)
        {
            writes_requested = false;
            if crate::maintenance::stage_wakes::has_due(&data_root, Instant::now()) {
                #[cfg(test)]
                let _launch = crate::maintenance::phase_runs::record_launch(
                    &data_root,
                    crate::maintenance::phase_runs::WRITES_TURN_LAUNCH,
                );
                match run_daemon_dfs_unfinished_writes_turn_in_blocking_task(
                    paths.clone(),
                    runtime.clone(),
                    resources,
                    shutdown.clone(),
                )
                .await
                {
                    // A turn that ran no lane phase leaves its stages due:
                    // they wait for the re-send timer, never in a loop.
                    Ok(DaemonDfsMaintenanceTickOutcome::Completed { .. }) => {
                        if crate::maintenance::stage_wakes::has_due(&data_root, Instant::now()) {
                            writes_retry_at = Instant::now()
                                .checked_add(DFS_MAINTENANCE_TASK_COMPLETION_POLL_INTERVAL);
                        }
                    }
                    // Foreground work took admission first: the release of
                    // that admission, or this bounded re-send timer.
                    Ok(DaemonDfsMaintenanceTickOutcome::Deferred)
                    | Ok(DaemonDfsMaintenanceTickOutcome::Continued) => {
                        writes_retry_at = Instant::now()
                            .checked_add(DFS_MAINTENANCE_TASK_COMPLETION_POLL_INTERVAL);
                    }
                    Err(error) => {
                        tracing::warn!(%error, "DFS unfinished writes turn failed");
                        writes_retry_at = Instant::now()
                            .checked_add(DFS_MAINTENANCE_TASK_COMPLETION_POLL_INTERVAL);
                    }
                }
            }
        }
    }
}

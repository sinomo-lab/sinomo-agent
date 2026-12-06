//! The Raft permit fences policy Apply. Only the local metadata effect needs
//! shard admission. The permit stays in the blocking worker if the RPC leaves.
use super::*;

pub(crate) struct PlacementDispatch {
    #[cfg(test)]
    hook: Option<(Arc<DaemonDfsPreDispatchTestHook>, DfsMessageCommand)>,
    cut: Option<crate::placement::PlacementAdmission>,
    control: DaemonDfsControlPlaneKvClient,
    permit: Option<crate::control_plane::DfsPlacementAuthorityPermit>,
    _local_turn: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl PlacementDispatch {
    pub(super) fn take_cut(&mut self) -> Option<crate::placement::PlacementAdmission> {
        self.cut.take()
    }

    pub(super) fn release(mut self) -> Result<(), crate::DfsError> {
        if let Some(permit) = self.permit.as_mut() {
            #[cfg(test)]
            if let Some((hook, command)) = self.hook.as_ref() {
                hook(
                    DaemonDfsPreDispatchTestPoint::PlacementPermitQuorum { releasing: true },
                    Some(command),
                    None,
                )?;
            }
            let _span = tracing::trace_span!(target: "sinomo.perf", "dfs.repair.authority.release", stage = "dfs.repair.authority.release").entered();
            crate::placement::release_placement_permit(&mut self.control, permit)?;
        }
        Ok(())
    }
}

pub(super) async fn acquire(
    data: &SinomoDataDir,
    paths: &ClusterPaths,
    peer: &DaemonDfsMessagePeerSnapshot,
    message: &DfsMessageCommand,
    preflight: Option<&DaemonDfsMetadataAuthorityPreflight>,
    owner: &Arc<DaemonDataOwnerLock>,
    runtime: &tokio::runtime::Handle,
    served: &crate::DfsServedRequestScope,
) -> Result<Option<PlacementDispatch>, DaemonError> {
    let crate::DfsNetworkMessage::NamespaceRequest(command) = &message.routed_message.message
    else {
        return Ok(None);
    };
    let crate::DfsNamespaceOperation::ReconcilePlacement { path, job_id, .. } = &command.operation
    else {
        return Ok(None);
    };
    let Some(preflight) = preflight else {
        return Ok(None);
    };
    let Some(shards) = preflight
        .authority
        .configuration_snapshot()
        .metadata_shards(&command.file_system_id)?
    else {
        return Ok(None);
    };
    let shard = crate::select_metadata_shard_config_for_path_strict_default_sifs_split(
        &command.file_system_id,
        &shards,
        path,
    )?;
    if command.requesting_node_id != message.routed_message.source_node_id
        || command.file_system_id != crate::sifs_file_system_id()
        || !shard.is_some_and(|shard| {
            shard.primary_node_id == peer.local_node_id
                && command.authority_shards.as_slice() == [shard]
        })
    {
        // Normal receiver validation retains the typed redirect/rejection.
        return Ok(None);
    }
    acquire_for(
        data,
        paths,
        peer,
        message,
        preflight,
        owner,
        runtime,
        served,
        job_id,
        &command.file_system_id,
        Some(path),
    )
    .await
    .map(Some)
}

/// Called only after the detached return was bound to its authenticated original
/// request and routed to this primary. Current table ownership is checked in the lane.
pub(super) async fn acquire_for_receipt(
    data: &SinomoDataDir,
    paths: &ClusterPaths,
    peer: &DaemonDfsMessagePeerSnapshot,
    message: &DfsMessageCommand,
    preflight: &DaemonDfsMetadataAuthorityPreflight,
    owner: &Arc<DaemonDataOwnerLock>,
    runtime: &tokio::runtime::Handle,
) -> Result<Option<PlacementDispatch>, DaemonError> {
    let crate::DfsNetworkMessage::RepairReplicaResponse(response) = &message.routed_message.message
    else {
        return Ok(None);
    };
    if !matches!(
        response.result,
        crate::DfsBlobTransferResult::Committed { .. }
            | crate::DfsBlobTransferResult::Durable { .. }
    ) {
        return Ok(None);
    }
    let Some(job_id) =
        crate::placement::placement_reconciliation_job_id_from_intent_id(&response.intent_id)
    else {
        return Ok(None);
    };
    let served = crate::DfsServedRequestScope::default();
    acquire_for(
        data,
        paths,
        peer,
        message,
        preflight,
        owner,
        runtime,
        &served,
        job_id,
        &response.file_system_id,
        None,
    )
    .await
    .map(Some)
}

async fn acquire_for(
    data: &SinomoDataDir,
    paths: &ClusterPaths,
    peer: &DaemonDfsMessagePeerSnapshot,
    message: &DfsMessageCommand,
    preflight: &DaemonDfsMetadataAuthorityPreflight,
    owner: &Arc<DaemonDataOwnerLock>,
    runtime: &tokio::runtime::Handle,
    served: &crate::DfsServedRequestScope,
    job_id: &str,
    file_system_id: &crate::DfsFileSystemId,
    path: Option<&str>,
) -> Result<PlacementDispatch, DaemonError> {
    #[cfg(test)]
    let hook = daemon_dfs_pre_dispatch_test_hook(data).map(|hook| (hook, message.clone()));
    let host = registered_dfs_runtime_host(data)?.ok_or_else(|| DaemonError::Parse {
        detail: "placement admission requires a registered DFS runtime".into(),
    })?;
    let started = std::time::Instant::now();
    // Only the local SIFS holder can release this queue. Competing scanner and
    // receipt workers otherwise repeatedly win each other's release notification
    // and a refused scan drops into the routine maintenance backoff.
    let local_turn = if file_system_id == &crate::sifs_file_system_id() {
        let until = served
            .deadline_within(
                std::time::Instant::now()
                    .checked_add(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT),
            )
            .expect("bounded placement queue wait");
        let turn = tokio::select! {
            biased;
            _ = served.cancellation().cancelled() => None,
            _ = host.shutting_down.cancelled() => None,
            _ = tokio::time::sleep_until(until.into()) => None,
            turn = Arc::clone(&host.placement_turn).lock_owned() => Some(turn),
        }
        .ok_or_else(|| crate::placement::placement_permit_unavailable(job_id))?;
        Some(turn)
    } else {
        None
    };
    let permit_key = crate::placement_authority_permit_key(file_system_id);
    let mut publication = preflight.authority.subscribe_configuration_snapshot();
    let mut control = DaemonDfsControlPlaneKvClient::new_daemon_client_on_runtime(paths, runtime);
    #[cfg(test)]
    let mut observation =
        crate::test_runtime::observe_placement_authority_call(&data.root(), owner, job_id, path);
    let mut outcome = None;
    for attempt in 0..crate::placement::PLACEMENT_AUTHORITY_ACQUIRE_RETRIES {
        // Subscribe before the CAS so a release concurrent with its refusal is visible.
        let before = publication
            .borrow_and_update()
            .covering_revision(&permit_key);
        let local = peer.local_node_id.clone();
        let file_system_id = file_system_id.clone();
        let job_id = job_id.to_owned();
        let path = path.map(str::to_owned);
        let data_owner = Arc::clone(owner);
        #[cfg(test)]
        let attempt_hook = hook.clone();
        let (next_control, result) =
            crate::runtime_publish::run_owned_dfs_blocking(&host, move || {
                let _owner = data_owner;
                let mut control = control;
                let run = (|| {
                    let _span =
                        tracing::trace_span!(target: "sinomo.perf", "dfs.repair.authority.acquire",
                    stage = "dfs.repair.authority.acquire", job_id, item_count = 1)
                        .entered();
                    #[cfg(test)]
                    if attempt == 0
                        && let Some((hook, command)) = attempt_hook
                    {
                        hook(
                            DaemonDfsPreDispatchTestPoint::PlacementPermitQuorum {
                                releasing: false,
                            },
                            Some(&command),
                            None,
                        )?;
                    }
                    crate::placement::try_placement_permit(
                        &mut control,
                        &local,
                        &file_system_id,
                        &job_id,
                        match path.as_deref() {
                            Some(path) => crate::placement::PlacementPermitScope::Job(Some(path)),
                            None => crate::placement::PlacementPermitScope::RepairReply,
                        },
                    )
                })();
                (control, run)
            })
            .await
            .map_err(|error| DaemonError::Network {
                address: "DFS placement admission".into(),
                detail: error.to_string(),
            })?;
        control = next_control;
        match result {
            Err(error) => {
                outcome = Some(Err(error));
                break;
            }
            Ok(crate::placement::PlacementPermitAttempt::Finished(result)) => {
                #[cfg(test)]
                let result = result.map(|(job, config, permit)| {
                    let permit =
                        permit.with_native_observation(observation.take(), job.state.clone());
                    (job, config, permit)
                });
                outcome = Some(Ok(result));
                break;
            }
            Ok(crate::placement::PlacementPermitAttempt::Retry { page_budget }) => {
                if attempt + 1 == crate::placement::PLACEMENT_AUTHORITY_ACQUIRE_RETRIES {
                    break;
                }
                let Some(before) = before else { continue };
                let Some(until) = served.deadline_within(started.checked_add(page_budget)) else {
                    continue;
                };
                // Only the asynchronous ingress may park here. The current holder can
                // finish on the same shard. A publication schedules another ordinary
                // CAS; it never grants the permit or releases another process's holder.
                #[cfg(test)]
                if let Some((hook, command)) = &hook {
                    hook(
                        DaemonDfsPreDispatchTestPoint::PlacementPermitRetry,
                        Some(command),
                        None,
                    )?;
                }
                let waiting = std::time::Instant::now();
                let ready = tokio::select! {
                    biased;
                    _ = served.cancellation().cancelled() => false,
                    _ = host.shutting_down.cancelled() => false,
                    _ = tokio::time::sleep_until(until.into()) => false,
                    result = publication.wait_for(|current| {
                        current.covering_revision(&permit_key).is_some_and(|rev| rev > before)
                            && matches!(current.entry(&permit_key), Some(None))
                    }) => result.is_ok(),
                };
                tracing::trace!(target: "sinomo.dfs.perf", stage = "dfs.placement.permit_retry",
                    ready, attempt, wait_us = waiting.elapsed().as_micros() as u64,
                    "placement permit retry wait");
                if !ready {
                    break;
                }
            }
        }
    }
    let (job, permit) = match outcome
        .unwrap_or_else(|| Err(crate::placement::placement_permit_unavailable(job_id)))
    {
        Ok(Some((job, config, permit))) => (Ok(Some((job, config))), Some(permit)),
        Ok(None) => (Ok(None), None),
        Err(error) => (Err(error), None),
    };
    let cut = match &message.routed_message.message {
        crate::DfsNetworkMessage::NamespaceRequest(command) => {
            crate::placement::PlacementAdmission::Namespace(crate::placement::AdmittedPlacement {
                command: command.clone(),
                job: job.map(|cut| {
                    cut.map(|(job, _)| {
                        let config = job.accepted_config.clone();
                        (job, config)
                    })
                }),
            })
        }
        crate::DfsNetworkMessage::RepairReplicaResponse(response) => {
            crate::placement::PlacementAdmission::RepairReceipt {
                intent_id: response.intent_id.clone(),
                job: job?,
            }
        }
        _ => unreachable!("validated placement ingress"),
    };
    Ok(PlacementDispatch {
        #[cfg(test)]
        hook,
        _local_turn: local_turn,
        cut: Some(cut),
        control,
        permit,
    })
}

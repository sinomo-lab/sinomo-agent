use crate::service::VaultService;
use crate::{Error, Result, authority};

use serde::{Serialize, de::DeserializeOwned};
use sinomo_api::vault::{self, ConfirmUse, ForwardUse, UseRequest};
use sinomo_core::{
    Id,
    network::{
        ClusterObjectRpcOptions, DestinationProcessAffinity, ObjectRpcCall, RoutedSessionProtection,
    },
    service::ClusterAccess,
};
use std::time::{Duration, Instant};

const MAX_RESPONSE: usize = 8 * 1024 * 1024;
const USE_TIMEOUT: Duration = Duration::from_secs(90);

#[cfg(test)]
mod tests;

pub(crate) struct PendingUse {
    digest: [u8; 32],
    peer: Id,
    member_key: String,
    expires: Instant,
}

fn digest(command: &ForwardUse) -> Result<[u8; 32]> {
    serde_json::to_vec(command)
        .map(|bytes| *blake3::hash(&bytes).as_bytes())
        .map_err(|_| Error::Invalid)
}

impl VaultService {
    pub(crate) async fn protected_rpc<
        Q: Serialize + Send + 'static,
        T: DeserializeOwned + Send + 'static,
    >(
        &self,
        node: &Id,
        route: &'static str,
        request: Q,
        timeout: Duration,
    ) -> Result<T> {
        let transport = self.transport.as_ref().ok_or(Error::Stale)?;
        let call =
            ObjectRpcCall::encode_value(route, "vault", request).map_err(|_| Error::Invalid)?;
        let options = ClusterObjectRpcOptions::default()
            .with_destination_process_affinity(DestinationProcessAffinity::MainDaemon)
            .with_routed_session_protection(RoutedSessionProtection::Aead)
            .with_overall_timeout(timeout);
        let result = transport
            .call_async(node, call, options, true)
            .await
            .map_err(|_| Error::Unavailable)?;
        let response = result
            .into_materialized_value_response(MAX_RESPONSE + 65536)
            .await
            .map_err(|_| Error::Unavailable)?;
        if response.route != route || response.error_detail().is_err() {
            return Err(Error::Unavailable);
        }
        response.decode_body().map_err(|_| Error::Unavailable)
    }

    pub(crate) fn arm_confirmation(
        &self,
        operation: Id,
        peer: &Id,
        member_key: &str,
        digest: [u8; 32],
        timeout: Duration,
    ) -> Result<()> {
        let mut pending = self.pending.lock().map_err(|_| Error::Storage)?;
        let now = Instant::now();
        pending.retain(|_, entry| entry.expires > now);
        if pending.contains_key(&operation) || pending.len() >= 128 {
            return Err(Error::Unavailable);
        }
        pending.insert(
            operation,
            PendingUse {
                peer: peer.clone(),
                member_key: member_key.into(),
                digest,
                expires: now + timeout,
            },
        );
        Ok(())
    }
    pub(crate) fn confirm(&self, input: ConfirmUse, peer: &Id, key: &str) -> Result<bool> {
        let mut pending = self.pending.lock().map_err(|_| Error::Storage)?;
        let record = pending.get(&input.operation_id).ok_or(Error::Denied)?;
        if record.expires <= Instant::now()
            || record.peer != *peer
            || record.member_key != key
            || record.digest != input.digest
        {
            return Err(Error::Denied);
        }
        pending.remove(&input.operation_id);
        Ok(true)
    }

    pub(crate) async fn use_local(
        &self,
        cluster: &dyn ClusterAccess,
        component: &str,
        request: UseRequest,
    ) -> Result<serde_json::Value> {
        if request.participant.is_some()
            && (component != vault::MODEL_HOST || request.agent.is_none())
        {
            return Err(Error::Denied);
        }
        let workload = match (&request.agent, component) {
            (Some(session), vault::MODEL_HOST) => format!("agent-session/{session}"),
            (Some(_), _) => return Err(Error::Denied),
            (None, _) => format!("component/{component}"),
        };
        let (cluster_id, local) = self.local_ids()?;
        let revision = authority::current_binding(cluster, &cluster_id, &request.reference)
            .await?
            .ok_or_else(|| {
                if request.action.operation().starts_with("provider.") {
                    Error::Reauthenticate
                } else {
                    Error::Denied
                }
            })?;
        let pinned = match &request.action {
            vault::VaultAction::Voice {
                handle: Some(h), ..
            } => Some(h.node.clone()),
            _ => None,
        };
        if pinned.as_ref().is_none_or(|n| n == &local)
            && let Some(holder) = revision.placement.recipients.get(&local)
        {
            // A locked or unsynchronized local copy can defer to a ready replica.
            if self.ready(cluster, &request.reference, None).await.is_ok() {
                return self
                    .execute(cluster, &local, &holder.member_key, &workload, &request)
                    .await;
            }
        }
        let receipt = match &request.action {
            vault::VaultAction::Record { invocation, .. } => Some(invocation.clone()),
            _ => None,
        };
        let ready_route = if receipt.is_some() {
            vault::records::READY_RECORD
        } else {
            vault::READY
        };
        for (target, holder) in &revision.placement.recipients {
            if target == &local || pinned.as_ref().is_some_and(|node| node != target) {
                continue;
            }
            let ready: Result<vault::ReplicaState> = self
                .protected_rpc(
                    target,
                    ready_route,
                    request.reference.clone(),
                    Duration::from_secs(3),
                )
                .await;
            if ready.ok() != Some(vault::ReplicaState::Current(revision.ciphertext_digest)) {
                continue;
            }
            let route = if receipt.is_some() {
                vault::records::FORWARD_RECORD
            } else {
                vault::FORWARD
            };
            // This one-use challenge authenticates the forwarding hop. The receipt
            // inside the signed request digest survives a lost reply.
            let command = ForwardUse {
                operation_id: Id::generate(),
                executor: target.clone(),
                workload,
                request,
            };
            let operation = command.operation_id.clone();
            self.arm_confirmation(
                operation.clone(),
                target,
                &holder.member_key,
                digest(&command)?,
                USE_TIMEOUT,
            )?;
            let result: Result<Result<serde_json::Value>> = self
                .protected_rpc(target, route, command, USE_TIMEOUT)
                .await;
            self.pending
                .lock()
                .map_err(|_| Error::Storage)?
                .remove(&operation);
            // An accepted invocation can have an external effect even if its reply was lost.
            return result
                .map_err(|_| receipt.map_or(Error::UnknownOutcome, Error::RecordUnknown))?;
        }
        Err(Error::Unavailable)
    }

    pub(crate) async fn replica_state(
        &self,
        cluster: &dyn ClusterAccess,
        reference: &crate::ItemRef,
        peer: Option<(&Id, &str)>,
    ) -> vault::ReplicaState {
        match self.ready(cluster, reference, peer).await {
            Ok(digest) => vault::ReplicaState::Current(digest),
            Err(Error::Locked) => vault::ReplicaState::Locked,
            Err(Error::MissingRevision) => vault::ReplicaState::Pending,
            Err(_) => vault::ReplicaState::Unavailable,
        }
    }

    pub(crate) async fn ready(
        &self,
        cluster: &dyn ClusterAccess,
        reference: &crate::ItemRef,
        peer: Option<(&Id, &str)>,
    ) -> Result<[u8; 32]> {
        let (cluster_id, local) = self.local_ids()?;
        let (_, revision) =
            authority::resolve(cluster, &cluster_id, reference, &local, peer).await?;
        let live = self.live.lock().map_err(|_| Error::Storage)?;
        live.store.check_enrollment(
            &cluster_id,
            &local,
            &revision.placement.recipients[&local].member_key,
        )?;
        live.store.reconcile_floor(&local, &revision)?;
        live.store.envelope(&revision)?;
        Ok(revision.ciphertext_digest)
    }

    pub(crate) async fn forwarded(
        &self,
        cluster: &dyn ClusterAccess,
        peer: &Id,
        key: &str,
        command: ForwardUse,
    ) -> Result<serde_json::Value> {
        let (_, local) = self.local_ids()?;
        if command.executor != local {
            return Err(Error::Denied);
        }
        self.ready(cluster, &command.request.reference, Some((peer, key)))
            .await?;
        let confirmation = ConfirmUse {
            operation_id: command.operation_id.clone(),
            digest: digest(&command)?,
        };
        let confirmed: bool = self
            .protected_rpc(peer, vault::CONFIRM, confirmation, Duration::from_secs(5))
            .await?;
        if !confirmed {
            return Err(Error::Denied);
        }
        self.execute(cluster, peer, key, &command.workload, &command.request)
            .await
    }

    async fn execute(
        &self,
        cluster: &dyn ClusterAccess,
        origin: &Id,
        origin_key: &str,
        workload: &str,
        input: &UseRequest,
    ) -> Result<serde_json::Value> {
        let record = matches!(input.action, vault::VaultAction::Record { .. });
        let invocation = match &input.action {
            vault::VaultAction::Record { invocation, .. } => invocation.clone(),
            _ => Id::generate(),
        };
        if matches!(input.action, vault::VaultAction::DescribeRecord) {
            return self
                .execute_grant(cluster, origin, origin_key, workload, input, &invocation)
                .await;
        }
        let (_, node) = self.local_ids()?;
        let mut event = vault::records::AuditEvent {
            recipient_receipt: false,
            time: crate::audit::now(),
            reference: input.reference.clone(),
            origin: origin.clone(),
            executor: node,
            workload: workload.into(),
            operation: input.action.operation().into(),
            outcome: "pending".into(),
            invocation: invocation.clone(),
        };
        if !record {
            self.live
                .lock()
                .map_err(|_| Error::Storage)?
                .store
                .audit(&event)?;
        }
        let result = self
            .execute_grant(cluster, origin, origin_key, workload, input, &invocation)
            .await;
        if record
            && (result.is_ok()
                || matches!(
                    result,
                    Err(Error::RecordUnknown(_) | Error::RecordNotApplied(_))
                ))
        {
            return result;
        }
        event.time = crate::audit::now();
        event.outcome = match &result {
            Ok(_) => "completed",
            Err(Error::UnknownOutcome) => "unknown",
            Err(Error::Denied) => "denied",
            Err(_) => "failed",
        }
        .into();
        if self
            .live
            .lock()
            .map_err(|_| Error::Storage)?
            .store
            .audit(&event)
            .is_err()
            && result.is_ok()
        {
            return Err(Error::UnknownOutcome);
        }
        result
    }
    async fn execute_grant(
        &self,
        cluster: &dyn ClusterAccess,
        origin: &Id,
        origin_key: &str,
        workload: &str,
        input: &UseRequest,
        invocation: &Id,
    ) -> Result<serde_json::Value> {
        let (cluster_id, local) = self.local_ids()?;
        let (head, revision) = authority::resolve(
            cluster,
            &cluster_id,
            &input.reference,
            &local,
            Some((origin, origin_key)),
        )
        .await?;
        let item = {
            let mut replica = self.live.lock().map_err(|_| Error::Storage)?;
            let holder = &revision.placement.recipients[&local];
            replica
                .store
                .check_enrollment(&cluster_id, &local, &holder.member_key)?;
            let item = replica.store.item(&local, &revision)?;
            if let Some(owner) = &item.module_owner
                && (owner.isolated_recipient.is_some()
                    || !matches!(input.action, vault::VaultAction::Firebase { .. })
                    || workload
                        != format!(
                            "component/module-vault/{}/{}",
                            owner.module, owner.namespace
                        ))
            {
                return Err(Error::Denied);
            }

            replica.last_use = Instant::now();
            item
        };
        if matches!(input.action, vault::VaultAction::DescribeRecord) {
            return self
                .describe_record(
                    cluster,
                    &input.reference,
                    &head,
                    &revision,
                    &item,
                    origin,
                    origin_key,
                    workload,
                    input.participant.as_ref(),
                )
                .await;
        }
        // Provider setup grants Chat to the model service. A chat turn carries its
        // session identity as well, including when forwarded to another holder.
        let model_service = (input.agent.as_ref().is_some_and(|session| {
            workload.strip_prefix("agent-session/") == Some(session.as_str())
        }) && matches!(
            input.action,
            vault::VaultAction::DeepSeekChat { .. }
                | vault::VaultAction::ProviderChat { .. }
                | vault::VaultAction::OAuth {
                    kind: vault::OAuthOperation::Chat,
                    ..
                }
        ))
        .then(|| format!("component/{}", vault::MODEL_HOST));
        let permits = |grant: &crate::UseGrant, subject: &str| {
            crate::records::permits_use(
                &cluster_id,
                &item,
                grant,
                origin,
                origin_key,
                subject,
                input.participant.as_ref(),
                input.action.operation(),
                input.action.destination(),
            )
        };
        let grant = item
            .grants
            .iter()
            .find(|grant| {
                permits(grant, workload)
                    || model_service
                        .as_deref()
                        .is_some_and(|host| permits(grant, host))
            })
            .ok_or(Error::Denied)?;
        if let vault::VaultAction::Record {
            binding, invoice, ..
        } = &input.action
        {
            if binding.reference != input.reference {
                return Err(Error::Denied);
            }
            match binding.operation {
                vault::records::RecordOperation::Invoice
                    if !invoice
                        .as_deref()
                        .is_some_and(vault::records::valid_invoice) =>
                {
                    return Err(Error::Invalid);
                }
                vault::records::RecordOperation::Submit if invoice.is_some() => {
                    return Err(Error::Invalid);
                }
                _ => (),
            }
        }
        if !matches!(&input.action, vault::VaultAction::Record { .. })
            && let vault::records::GrantLifetime::Once(id) = &grant.lifetime
        {
            crate::claims::reserve(cluster, &input.reference, &head, &revision, id, invocation)
                .await?;
        }
        let identity = vault::EffectIdentity {
            node: local.clone(),
            source: origin.clone(),
            workload: workload.into(),
            item: input.reference.clone(),
            policy_revision: crate::withdrawal::effect_epoch(&head, &revision),
        };
        let guard = || -> vault::CredentialGuardFuture<'_> {
            Box::pin(async {
                let deny = |_| vault::CredentialEffectError::Invalid;
                let (current, checked) = authority::resolve(
                    cluster,
                    &cluster_id,
                    &input.reference,
                    &local,
                    Some((origin, origin_key)),
                )
                .await
                .map_err(deny)?;
                if current != head || checked != revision {
                    return Err(vault::CredentialEffectError::Invalid);
                }
                self.live
                    .lock()
                    .map_err(|_| vault::CredentialEffectError::Unavailable)?
                    .store
                    .check_enrollment(
                        &cluster_id,
                        &local,
                        &revision.placement.recipients[&local].member_key,
                    )
                    .map_err(deny)
            })
        };
        let requested = match &input.action {
            vault::VaultAction::Firebase { .. } => Some(vault::RenewalProtocol::GoogleCloud),
            vault::VaultAction::OAuth { provider, .. } => Some(*provider),
            vault::VaultAction::Voice {
                provider: vault::VoiceProvider::Codex,
                ..
            } => Some(vault::RenewalProtocol::Codex),
            _ => None,
        };
        if revision.renewal != requested {
            return Err(Error::Denied);
        }
        if matches!(&input.action, vault::VaultAction::Record { .. }) {
            return self
                .submit_record(
                    cluster,
                    &head,
                    &revision,
                    &item,
                    grant,
                    &identity,
                    origin_key,
                    &input.action,
                    &guard,
                )
                .await;
        }
        if revision.renewal.is_none() {
            return self
                .executor
                .execute_checked(&identity, &input.action, &item.value, &guard)
                .await
                .map_err(crate::renewal::effect_error);
        }
        let (slot, token) = self
            .wait_token(cluster, &input.reference, &local, &head, &revision)
            .await?;
        let (confirmed, checked) = authority::resolve(
            cluster,
            &cluster_id,
            &input.reference,
            &local,
            Some((origin, origin_key)),
        )
        .await?;
        if confirmed != head || checked != revision {
            return Err(Error::Denied);
        }
        self.live
            .lock()
            .map_err(|_| Error::Storage)?
            .store
            .check_enrollment(
                &cluster_id,
                &local,
                &revision.placement.recipients[&local].member_key,
            )?;
        match self
            .executor
            .execute_checked(&identity, &input.action, &token, &guard)
            .await
        {
            Err(vault::CredentialEffectError::RefreshRequired) => {
                // A competing holder may already have published a newer access token.
                match self
                    .renew(
                        cluster,
                        &input.reference,
                        &head,
                        &revision,
                        &slot,
                        &token,
                        origin,
                        origin_key,
                        &local,
                    )
                    .await
                {
                    Ok(()) | Err(Error::Stale) => (),
                    Err(e) => return Err(e),
                }
                let (current, checked) = authority::resolve(
                    cluster,
                    &cluster_id,
                    &input.reference,
                    &local,
                    Some((origin, origin_key)),
                )
                .await?;
                if current != head || checked != revision {
                    return Err(Error::Denied);
                }
                let (latest, actual) = self
                    .wait_token(cluster, &input.reference, &local, &head, &revision)
                    .await?;
                if latest.modify_revision == slot.modify_revision {
                    return Err(Error::Reauthenticate);
                }
                self.executor
                    .execute_checked(&identity, &input.action, &actual, &guard)
                    .await
                    .map_err(crate::renewal::effect_error)
            }
            other => other.map_err(crate::renewal::effect_error),
        }
    }
}

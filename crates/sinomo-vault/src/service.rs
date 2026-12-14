use crate::{
    Error, ItemRef, Placement, Recipient, ReplicaStore, Result,
    authority::{self, ItemRefExt},
};
use age::x25519;
use ring::signature::KeyPair as _;
use sinomo_api::vault::{
    self, Challenge, OperatorCommand, OperatorReply, OperatorRequest, SealedCommand, Transfer,
};
use sinomo_core::{
    Id,
    cluster::read_cluster_state_without_kv,
    local::SinomoDataDir,
    network::{ClusterPaths, ObjectRpcRequest, RoutedSessionProtection},
    node::load_or_create_main_node_identity,
    service::{
        ClusterAccess, Service, ServiceContext, ServiceDisposition, ServiceError, ServiceFuture,
        ServiceRegistryBuilder, ServiceRoute,
    },
    storage::{StorageContractError, StorageLayout, StorageRing},
};
use sinomo_module::{
    ComponentDescriptor, ComponentError, ComponentObjectRpcTransport, ServiceOffer,
    StaticComponentFactory,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use zeroize::Zeroizing;

const OWNER: &str = "sinomo-vault";
const CHALLENGE_TTL: Duration = Duration::from_secs(45);
const IDLE_LOCK: Duration = Duration::from_secs(15 * 60);
const MAX_COMMAND: usize = 2 * 1024 * 1024;

pub(crate) struct LiveReplica {
    pub(crate) store: ReplicaStore,
    pub(crate) last_use: Instant,
}

#[derive(Clone)]
pub(crate) struct VaultService {
    unlock_epoch: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) refresher: Arc<crate::CredentialRefresher>,
    pub(crate) executor: Arc<dyn vault::CredentialEffects>,
    foreground: Arc<Mutex<BTreeMap<Id, Foreground>>>,
    pub(crate) cluster: Option<Arc<dyn ClusterAccess>>,
    unlocked: Arc<tokio::sync::Notify>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    pub(crate) changes: tokio::sync::watch::Sender<u64>,
    pub(crate) pending: Arc<Mutex<BTreeMap<Id, crate::usage::PendingUse>>>,
    pub(crate) data: SinomoDataDir,
    pub(crate) live: Arc<Mutex<LiveReplica>>,
    challenges: Arc<Mutex<BTreeMap<Id, (Instant, x25519::Identity)>>>,
    pub(crate) transport: Option<Arc<dyn ComponentObjectRpcTransport>>,
}

impl From<Error> for ServiceError {
    fn from(error: Error) -> Self {
        ServiceError::Service(error.to_string())
    }
}

pub fn register_storage_paths(
    layout: &mut StorageLayout,
) -> std::result::Result<(), StorageContractError> {
    layout.register_escape_path(
        OWNER,
        StorageRing::R1,
        "vault",
        "encrypted replica database and its transaction journals",
    )
}

pub fn component_factory(
    module_host: Arc<crate::ModuleVaultHost>,
    load_external: fn(
        &SinomoDataDir,
        &vault::unlock::UnlockPolicy,
    ) -> std::result::Result<crate::SecretValue, String>,
    make_executor: fn() -> Arc<dyn vault::CredentialEffects>,
    refresher: Arc<crate::CredentialRefresher>,
) -> std::result::Result<StaticComponentFactory, ComponentError> {
    let peer_offer = ServiceOffer::new("credential-replicas", "sinomo.vault.replica", "1.0.0")
        .cluster_visible()
        .with_route(vault::withdrawal::INSTALL)
        .with_route(vault::REPLICA)
        .with_route(vault::FORWARD)
        .with_route(vault::records::READY_RECORD)
        .with_route(vault::records::FORWARD_RECORD)
        .with_route(vault::records::RECONCILE)
        .with_route(vault::CONFIRM)
        .with_route(vault::READY)
        .with_route(vault::ENROLLMENT)
        .with_route(vault::AUDIT_QUERY)
        .with_route(vault::FETCH_RENEWAL)
        .with_route(vault::FETCH)
        .with_route(vault::WRITER_APPROVE)
        .with_route(vault::WRITER_PROTOCOL)
        .with_route(vault::provider::HOLDER_CHAT_ACCESS)
        .with_route(vault::VERIFY_PROVIDER);
    let offer = ServiceOffer::new("credential-vault", "sinomo.vault", "1.0.0")
        .with_operation(sinomo_module::ServiceOperationOffer::new("use").at_route(vault::USE))
        .with_operation(
            sinomo_module::ServiceOperationOffer::new("actions").at_route(vault::ACTIONS),
        );
    let descriptor = ComponentDescriptor::new(OWNER, env!("CARGO_PKG_VERSION"))
        .with_display_name("Credential vault")
        .with_offer(offer)
        .with_offer(
            ServiceOffer::new(
                "module-private-storage",
                sinomo_module_api::vault::INTERFACE,
                sinomo_module_api::vault::VERSION,
            )
            .with_operation(sinomo_module::ServiceOperationOffer::new(
                sinomo_module_api::vault::ACCESS,
            )),
        )
        .with_offer(peer_offer);
    StaticComponentFactory::new(descriptor, move |ctx, scope| {
        let live = Arc::new(Mutex::new(LiveReplica {
            store: ReplicaStore::new(ctx.data_dir()),
            last_use: Instant::now(),
        }));
        let unlocked = Arc::new(tokio::sync::Notify::new());
        let executor = make_executor();
        let stop_effects = executor.clone();
        scope.defer(move || stop_effects.invalidate(None, None));
        let service = VaultService {
            unlock_epoch: Default::default(),
            foreground: Default::default(),
            executor: executor.clone(),
            refresher: refresher.clone(),
            unlocked: unlocked.clone(),
            cluster: ctx.cluster_access(),
            wake: Arc::default(),
            changes: tokio::sync::watch::channel(0).0,
            pending: Arc::default(),
            data: ctx.data_dir().clone(),
            live: live.clone(),
            challenges: Arc::default(),
            transport: ctx.object_rpc_transport(),
        };
        if let Some(runtime) = ctx.runtime() {
            let start = service.clone();
            scope.own_task(
                "vault startup unlock",
                runtime.spawn(async move {
                    let data = start.data.clone();
                    let result =
                        tokio::task::spawn_blocking(move || -> Result<Option<ReplicaStore>> {
                            let mut store = ReplicaStore::new(&data);
                            if store.initialized()? && !store.requires_passphrase()? {
                                let proof = ReplicaStore::node_credential(&data)?;
                                store.unlock(proof.expose_secret().as_bytes())?;
                                return Ok(Some(store));
                            }
                            let policy = match store.unlock_policy() {
                                Ok(Some(p)) if p.unattended => p,
                                Ok(_) | Err(Error::NotInitialized) => return Ok(None),
                                Err(e) => return Err(e),
                            };
                            let key = load_external(&data, &policy).map_err(|_| Error::Locked)?;
                            store.unlock_external(&policy.id, &key)?;
                            Ok(Some(store))
                        })
                        .await;
                    if let Ok(Ok(Some(store))) = result
                        && let Ok(mut live) = start.live.lock()
                        && start
                            .unlock_epoch
                            .load(std::sync::atomic::Ordering::Acquire)
                            == 0
                    {
                        live.store = store;
                        live.last_use = Instant::now();
                        start.wake.notify_one();
                        start.unlocked.notify_one();
                    }
                }),
            );
        }
        if let (Some(runtime), Some(cluster)) = (ctx.runtime(), ctx.cluster_access()) {
            let paths = ClusterPaths::new(ctx.data_dir());
            let wake = service.wake.clone();
            let changes = service.changes.clone();
            let subscription =
                sinomo_core::cluster::subscribe_cluster_kv_committed_deltas(&paths, move |delta| {
                    if delta.events.iter().any(|e| {
                        (e.key.starts_with("/vault/items/")
                            || e.key.starts_with("/vault/rekeys/")
                            || e.key.starts_with("/vault/policy/")
                            || e.key.starts_with("/vault/renewals/"))
                            || e.key.starts_with("/cluster/members/")
                    }) {
                        changes.send_modify(|v| *v = v.wrapping_add(1));
                        wake.notify_one();
                    }
                });
            scope.defer(move || drop(subscription));
            let worker = service.clone();
            let mut stop = scope.shutdown_receiver();
            let mut connectivity =
                sinomo_core::network::__connectivity_store::subscribe_local_cluster_connectivity_routing_generation(
                    &paths,
                );
            scope.own_task(
                "credential replica synchronization",
                runtime.spawn(async move {
                    let mut retry = false;
                    loop {
                        tokio::select! {
                            _ = stop.changed() => break,
                            _ = worker.wake.notified() => {},
                            _ = connectivity.changed(), if retry => {},
                            _ = tokio::time::sleep(Duration::from_secs(30)), if retry => {},
                        }
                        retry = worker.reconcile(cluster.as_ref()).await.is_err();
                    }
                }),
            );
        }
        if let Some(runtime) = ctx.runtime() {
            let binding = module_host.activate(service.clone(), runtime.clone());
            scope.defer(move || drop(binding));
        }
        let idle_tickets = service.foreground.clone();
        scope.set_services(ServiceRegistryBuilder::default().register(service).build());
        if let Some(runtime) = ctx.runtime() {
            let mut stop = scope.shutdown_receiver();
            let expiry_effects = executor.clone();
            scope.own_task("vault idle lock", runtime.spawn(async move {
                loop {
                    let idle_lock_enabled = live.lock().is_ok_and(|replica| {
                        replica.store.is_unlocked() && !replica.store.managed
                    });
                    tokio::select! {
                        _ = stop.changed() => break,
                        _ = unlocked.notified(), if !idle_lock_enabled => {},
                        _ = tokio::time::sleep(Duration::from_secs(30)), if idle_lock_enabled => {
                            if let Ok(mut replica) = live.lock()
                                && !replica.store.managed
                                && replica.last_use.elapsed() >= IDLE_LOCK
                            {
                                replica.store.lock();
                                if let Ok(mut tickets)=idle_tickets.lock(){tickets.clear();}
                                expiry_effects.invalidate(None,None);
                            }
                        }
                    }
                }
            }));
        }
        Ok(())
    })
}

impl VaultService {
    fn signed_recipient(
        &self,
        store: &ReplicaStore,
        cluster_id: &Id,
        node: &Id,
    ) -> Result<Recipient> {
        let identity =
            load_or_create_main_node_identity(&self.data.root()).map_err(|_| Error::Crypto)?;
        let signer = identity.key_pair().map_err(|_| Error::Crypto)?;
        let mut local = Recipient {
            enrollment_signature: Vec::new(),
            member_key: identity.public_key,
            wrapping_key: store.public_key()?,
        };
        local.enrollment_signature = signer
            .sign(
                &local
                    .enrollment_message(cluster_id, node)
                    .map_err(|_| Error::Invalid)?,
            )
            .as_ref()
            .to_vec();
        Ok(local)
    }
    async fn enrollment_for_peer(
        &self,
        cluster: &dyn ClusterAccess,
        requested: &Id,
        peer: &Id,
        key: &str,
    ) -> Result<Recipient> {
        let (id, node) = self.local_ids()?;
        if &id != requested {
            return Err(Error::Denied);
        }
        let membership_key = sinomo_core::node::cluster_member_key(peer);
        let member = cluster
            .kv_get_authoritative_async(&membership_key)
            .await
            .map_err(|_| Error::Stale)?
            .value
            .ok_or(Error::Denied)?;
        let signer: sinomo_core::ClusterMemberRecord =
            member.decode().map_err(|_| Error::Denied)?;
        if member.key != membership_key
            || signer.cluster_id != id
            || &signer.node_id != peer
            || signer.node_public_key != key
            || !signer.state.is_authorized()
        {
            return Err(Error::Denied);
        }
        let candidate = {
            let live = self.live.lock().map_err(|_| Error::Storage)?;
            let c = self.signed_recipient(&live.store, &id, &node)?;
            live.store.check_enrollment(&id, &node, &c.member_key)?;
            c
        };
        authority::validate_recipients(cluster, &id, &[(node, candidate.clone())].into()).await?;
        Ok(candidate)
    }

    pub(crate) fn local_ids(&self) -> Result<(Id, Id)> {
        let paths = ClusterPaths::new(&self.data);
        let state = read_cluster_state_without_kv(&paths).map_err(|_| Error::Stale)?;
        Ok((state.cluster_id, state.local_node_id))
    }

    fn challenge(&self, nonce: Id) -> Result<Challenge> {
        let mut pending = self.challenges.lock().map_err(|_| Error::Storage)?;
        pending.retain(|_, (at, _)| at.elapsed() < CHALLENGE_TTL);
        if pending.len() >= 16 || pending.contains_key(&nonce) {
            return Err(Error::Denied);
        }
        let identity = x25519::Identity::generate();
        let mut challenge = Challenge {
            nonce: nonce.clone(),
            recipient: identity.to_public().to_string(),
            signature: vec![],
        };
        let signer = load_or_create_main_node_identity(&self.data.root())
            .map_err(|_| Error::Crypto)?
            .key_pair()
            .map_err(|_| Error::Crypto)?;
        challenge.signature = signer
            .sign(&challenge.signed_bytes().map_err(|_| Error::Invalid)?)
            .as_ref()
            .to_vec();
        pending.insert(nonce, (Instant::now(), identity));
        Ok(challenge)
    }

    fn unseal(&self, sealed: SealedCommand) -> Result<OperatorRequest> {
        let (at, key) = self
            .challenges
            .lock()
            .map_err(|_| Error::Storage)?
            .remove(&sealed.nonce)
            .ok_or(Error::Denied)?;
        if at.elapsed() >= CHALLENGE_TTL {
            return Err(Error::Denied);
        }
        let plaintext =
            Zeroizing::new(age::decrypt(&key, &sealed.ciphertext).map_err(|_| Error::Crypto)?);
        let request: OperatorRequest =
            serde_json::from_slice(&plaintext).map_err(|_| Error::Invalid)?;
        if request.nonce != sealed.nonce {
            return Err(Error::Denied);
        }
        Ok(request)
    }

    async fn manage(&self, ctx: &mut ServiceContext, request: OperatorRequest) -> Result<Vec<u8>> {
        let reply_key: x25519::Recipient = request
            .reply_key
            .parse()
            .map_err(|_| Error::InvalidRecipient)?;
        let nonce = request.reply_nonce.clone();
        let outcome = self
            .perform(ctx, request)
            .await
            .map_err(|error| error.to_string());
        let bytes =
            Zeroizing::new(serde_json::to_vec(&(nonce, outcome)).map_err(|_| Error::Invalid)?);
        age::encrypt(&reply_key, &bytes).map_err(|_| Error::Crypto)
    }

    async fn perform(
        &self,
        ctx: &mut ServiceContext,
        request: OperatorRequest,
    ) -> Result<OperatorReply> {
        let data = self.data.clone();
        let passphrase = request.passphrase;
        let external = match &request.command {
            OperatorCommand::UnlockExternal { id } => Some(id.clone()),
            _ => None,
        };
        let cluster_operation = !matches!(
            &request.command,
            OperatorCommand::UnlockExternal { .. }
                | OperatorCommand::EnableUnlock { .. }
                | OperatorCommand::DisableUnlock { .. }
        );
        let may_initialize = cluster_operation && ctx.cluster.is_some() && self.local_ids().is_ok();
        let epoch = self.unlock_epoch.load(std::sync::atomic::Ordering::Acquire);
        let store = tokio::task::spawn_blocking(move || {
            let mut store = ReplicaStore::new(&data);
            if let Some(id) = external {
                store.unlock_external(&id, &passphrase)?;
            } else if may_initialize && !store.initialized()? {
                store.open_managed(&data, &passphrase)?;
            } else {
                store.unlock(passphrase.expose_secret().as_bytes())?;
            }
            Ok::<_, Error>(store)
        })
        .await
        .map_err(|_| Error::Storage)??;
        let mut reply = OperatorReply::default();
        match request.command {
            OperatorCommand::AuthenticateForeground => {
                reply.foreground = Some(self.open_foreground()?);
            }
            OperatorCommand::Unlock | OperatorCommand::UnlockExternal { .. } => {
                self.unlock_epoch
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                reply.foreground = Some(self.open_foreground()?);
                let mut live = self.live.lock().map_err(|_| Error::Storage)?;
                live.store = store;
                live.last_use = Instant::now();
                self.wake.notify_one();
                self.unlocked.notify_one();
            }
            OperatorCommand::Lock => {
                self.unlock_epoch
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                self.executor.invalidate(None, None);
                self.foreground.lock().map_err(|_| Error::Storage)?.clear();
                self.live.lock().map_err(|_| Error::Storage)?.store.lock();
            }
            OperatorCommand::VerifyLocal => (),
            OperatorCommand::EnableUnlock {
                policy,
                expected,
                key,
            } => {
                self.unlock_epoch
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                store.enable_unlock(&policy, expected.as_ref(), &key)?;
            }
            OperatorCommand::DisableUnlock { id } => {
                self.unlock_epoch
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                store.disable_unlock(&id)?;
            }
            command => {
                let cluster = ctx.cluster.as_deref().ok_or(Error::Stale)?;
                let (cluster_id, node) = self.local_ids()?;
                let local = self.signed_recipient(&store, &cluster_id, &node)?;
                match store.check_enrollment(&cluster_id, &node, &local.member_key) {
                    Ok(()) => (),
                    Err(Error::Denied) => {
                        authority::validate_recipients(cluster, &cluster_id, &[(node.clone(), local.clone())].into()).await?;
                        store.enroll(&cluster_id, &node, &local.member_key)?;
                    }
                    Err(e) => return Err(e),
                }
                let connect_provider = matches!(command, OperatorCommand::ConnectProvider { .. });
                let foreground = connect_provider
                    .then(|| self.open_foreground())
                    .transpose()?;
                let activate = connect_provider || (store.managed && epoch == 0);
                let audit = crate::audit::change(&command);
                match command {
                    OperatorCommand::Enroll | OperatorCommand::Identity => (),
                    OperatorCommand::WithdrawalDirectory => {
                        reply.directories = self.directories(cluster, &store).await?
                    }
                    OperatorCommand::WithdrawPermit { reference, permit } => {
                        self.withdraw_permit(cluster, &store, &local, &reference, &permit)
                            .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::PrepareWithdrawalDevice {
                        reference,
                        node,
                        recipient,
                    } => {
                        self.prepare_device(cluster, &store, &reference, Some((node, recipient)))
                            .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::DisableWithdrawalDevice { reference } => {
                        self.prepare_device(cluster, &store, &reference, None)
                            .await?;
                        reply.reference = Some(reference);
                    }

                    OperatorCommand::ConnectProvider {
                        target,
                        credential,
                        scopes,
                    } => {
                        let (reference, account) = self
                            .connect_provider(cluster, &store, &local, target, credential, scopes)
                            .await?;
                        reply.reference = Some(reference);
                        reply.provider_account = Some(account);
                    }
                    OperatorCommand::Backup {
                        references,
                        recipient,
                    } => {
                        reply.archive = Some(
                            self.export_archive(cluster, &store, references, &recipient)
                                .await?,
                        )
                    }
                    OperatorCommand::ImportLegacyArchive {
                        archive,
                        recovery,
                        review,
                    } => {
                        use base64::{Engine as _, engine::general_purpose::STANDARD};
                        let archive = STANDARD.decode(archive).map_err(|_| Error::Invalid)?;
                        reply = store.import_legacy_archive(
                            &archive,
                            &recovery,
                            review,
                            &cluster_id,
                            &node,
                        )?;
                        if review.is_some() {
                            for (_, reference) in &reply.restored {
                                if !store.local_db()?.query_row("SELECT EXISTS(SELECT 1 FROM local_records WHERE reference=?1)", [reference.encode()], |row| row.get::<_, bool>(0))? {
                                    continue;
                                }
                                let handoff = self
                                    .publication_review(cluster, &store, reference, &[], &local)
                                    .await?;
                                self.publish_local(cluster, &store, handoff, &local).await?;
                            }
                        }
                    }
                    OperatorCommand::PreviewRestore {
                        archive,
                        recovery,
                        approve_node,
                    } => {
                        reply.restore_preview = Some(
                            self.plan_restore(
                                cluster,
                                &store,
                                &approve_node,
                                local.clone(),
                                &archive,
                                &recovery,
                            )
                            .await?
                            .preview,
                        );
                    }
                    OperatorCommand::ConfirmRestore {
                        archive,
                        recovery,
                        approve_node,
                        review,
                    } => {
                        let plan = self
                            .plan_restore(
                                cluster,
                                &store,
                                &approve_node,
                                local.clone(),
                                &archive,
                                &recovery,
                            )
                            .await?;
                        reply.restored = self
                            .apply_restore(cluster, &store, plan, Some(review))
                            .await?;
                    }
                    OperatorCommand::Restore {
                        archive,
                        recovery,
                        approve_node,
                    } => {
                        reply.restored = self
                            .restore_archive(
                                cluster,
                                &store,
                                &approve_node,
                                local.clone(),
                                &archive,
                                &recovery,
                            )
                            .await?
                    }
                    OperatorCommand::SetReveal {
                        reference,
                        node: target,
                        revision,
                        allow,
                    } => {
                        self.set_reveal(cluster, &store, &reference, &target, revision, allow)
                            .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::RevealField { reference, field } => {
                        reply.revealed = Some(
                            self.operator_value(cluster, &store, &reference, Some(&field))
                                .await?,
                        );
                    }
                    OperatorCommand::Reveal { reference } => {
                        reply.revealed = Some(
                            self.operator_value(cluster, &store, &reference, None)
                                .await?,
                        )
                    }
                    OperatorCommand::ReconcileRecord { reference, receipt } => {
                        reply.record_receipt = Some(
                            self.reconcile_record(cluster, &store, &reference, &receipt)
                                .await?,
                        );
                    }
                    OperatorCommand::Recent { reference } => {
                        (reply.recent, reply.missing_audit_nodes) =
                            self.collect_audit(cluster, &store, &reference).await?;
                    }
                    OperatorCommand::ApproveModule {
                        module,
                        artifact,
                        recipient,
                        previous,
                    } => {
                        let module_id = sinomo_module::parse_native_dylib_module_id(&module)
                            .map_err(|_| Error::Invalid)?;
                        let state = sinomo_module::read_native_dylib_module_loader_state(
                            &self.data.root(),
                            &module_id,
                        )
                        .map_err(|_| Error::Stale)?
                        .ok_or(Error::Denied)?;
                        if state.content_hash != artifact {
                            return Err(Error::SourceChanged);
                        }
                        store.approve_module(&module, &artifact, recipient, previous.as_deref())?;
                    }
                    OperatorCommand::RevokeModule { module } => store.revoke_module(&module)?,
                    OperatorCommand::ProbeProvider {
                        reference,
                        provider,
                        endpoint,
                        model,
                    } => {
                        use vault::ApiKeyProvider;
                        let payload = match provider {
                            ApiKeyProvider::Grok | ApiKeyProvider::Openai => {
                                serde_json::json!({"model":model,"input":"Reply OK.","max_output_tokens":16})
                            }
                            ApiKeyProvider::Gemini => {
                                serde_json::json!({"contents":[{"role":"user","parts":[{"text":"Reply OK."}]}],"generationConfig":{"maxOutputTokens":16}})
                            }
                            _ => {
                                serde_json::json!({"model":model,"messages":[{"role":"user","content":"Reply OK."}],"max_tokens":16})
                            }
                        };
                        self.use_local(
                            cluster,
                            vault::MODEL_HOST,
                            vault::UseRequest {
                                participant: None,
                                reference,
                                agent: None,
                                action: vault::VaultAction::ProviderChat {
                                    provider,
                                    endpoint,
                                    payload,
                                },
                            },
                        )
                        .await?;
                    }
                    OperatorCommand::Probe {
                        reference,
                        endpoint,
                        model,
                    } => {
                        self.use_local(cluster, vault::MODEL_HOST, vault::UseRequest {
                            participant:None,
                            reference, agent: None, action: vault::VaultAction::DeepSeekChat {
                                endpoint, payload: serde_json::json!({"model":model,"messages":[{"role":"user","content":"Reply OK."}],"max_tokens":16})
                            }
                        }).await?;
                    }
                    OperatorCommand::InspectProvider { reference, action } => {
                        reply.provider_result = Some(
                            self.use_local(
                                cluster,
                                vault::MODEL_HOST,
                                vault::UseRequest {
                                    participant: None,
                                    reference,
                                    agent: None,
                                    action,
                                },
                            )
                            .await?,
                        );
                    }
                    OperatorCommand::BindRetainedProvider {
                        provider,
                        account,
                        reference,
                        legacy,
                        expected,
                    } => {
                        reply.may_retire_source = self
                            .bind_retained_provider(
                                cluster,
                                &store,
                                &provider,
                                &account,
                                &reference,
                                legacy,
                                expected.as_ref(),
                            )
                            .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::CutoverLocalProviders { legacy, bindings } => {
                        self.cutover_local(cluster, &store, legacy, bindings)
                            .await?
                    }
                    OperatorCommand::CutoverProviders { bindings } => {
                        self.cutover(cluster, &store, bindings).await?
                    }
                    OperatorCommand::ImportProvider {
                        source,
                        item,
                        mut recipients,
                    } => {
                        if item.module_owner.is_some() {
                            return Err(Error::Denied);
                        }
                        recipients
                            .entry(node.clone())
                            .or_insert_with(|| local.clone());
                        if recipients.get(&node) != Some(&local) {
                            return Err(Error::InvalidRecipient);
                        }
                        reply.reference = Some(
                            store
                                .import_provider(
                                    cluster,
                                    &cluster_id,
                                    &node,
                                    &source,
                                    &item,
                                    recipients,
                                )
                                .await?,
                        );
                    }
                    OperatorCommand::Create {
                        item,
                        mut recipients,
                    } => {
                        if item.module_owner.is_some() {
                            return Err(Error::Denied);
                        }
                        recipients
                            .entry(node.clone())
                            .or_insert_with(|| local.clone());
                        if recipients.get(&node) != Some(&local) {
                            return Err(Error::InvalidRecipient);
                        }
                        authority::validate_recipients(cluster, &cluster_id, &recipients).await?;
                        let reference = ItemRef::new(&store)?;
                        let predecessor = authority::reserve(cluster, &reference).await?;
                        let placement = Placement {
                            owner_key: reference.owner_key,
                            cluster: cluster_id.clone(),
                            item: reference.item.clone(),
                            revision: 2,
                            recipients,
                        };
                        let (revision, envelope) = store.encrypt_owned(&placement, &item, None)?;
                        store.accept(&node, &revision, &envelope)?;
                        authority::publish(
                            cluster,
                            &cluster_id,
                            &reference,
                            &predecessor,
                            &store.signer()?,
                            Some(revision),
                        )
                        .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::PreviewPublication {
                        reference,
                        additional_holders,
                    } => {
                        reply.publication = Some(
                            self.publication_review(
                                cluster,
                                &store,
                                &reference,
                                &additional_holders,
                                &local,
                            )
                            .await?,
                        );
                    }
                    OperatorCommand::PublishLocal { review } => {
                        reply.reference = Some(review.reference.clone());
                        self.publish_local(cluster, &store, review, &local).await?;
                    }
                    OperatorCommand::CancelPublication { reference } => {
                        self.cancel_publication(cluster, &store, &reference).await?;
                    }
                    OperatorCommand::CheckEnrollment { node: target } => {
                        let candidate: Recipient = if target == node {
                            local.clone()
                        } else {
                            self.protected_rpc(
                                &target,
                                vault::ENROLLMENT,
                                cluster_id.clone(),
                                Duration::from_secs(4),
                            )
                            .await?
                        };
                        authority::validate_recipients(
                            cluster,
                            &cluster_id,
                            &[(target.clone(), candidate.clone())].into(),
                        )
                        .await?;
                        reply.node = Some(target);
                        reply.recipient = Some(candidate);
                    }
                    OperatorCommand::PlacementStatus { ref reference } => {
                        use futures_util::StreamExt;
                        let (head, revision, removals) =
                            authority::policy_state(cluster, &cluster_id, reference).await?;
                        crate::withdrawal::current_member(
                            cluster,
                            &cluster_id,
                            &node,
                            &local.member_key,
                        )
                        .await?;
                        let manages_retired = revision.is_none()
                            && authority::retired_manager(&head, &cluster_id, reference)?
                                .is_some_and(|m| m.node == node && m.recipient == local);
                        if !manages_retired
                            && store.signer()?.public_key().as_ref() != reference.owner_key
                            && !revision.as_ref().is_some_and(|r| {
                                (r.placement.recipients.get(&node) == Some(&local)
                                    && !removals.iter().any(|c| {
                                        c.node == node && c.through == r.placement.revision
                                    }))
                                    || r.withdrawal
                                        .as_ref()
                                        .and_then(|p| p.manager.as_ref())
                                        .is_some_and(|m| m.node == node && m.recipient == local)
                            })
                        {
                            return Err(Error::Denied);
                        }
                        reply.cleanup = self
                            .cleanup_status(cluster, &cluster_id, reference, &removals)
                            .await?;
                        let recipients = if let Some(mut r) = revision {
                            if crate::withdrawal::pending(&r) {
                                match crate::withdrawal::effective(cluster, &mut r).await {
                                    Ok(()) => (),
                                    Err(Error::RekeyPending) => reply.rekey_pending = true,
                                    Err(e) => return Err(e),
                                }
                            }
                            r.placement.recipients.retain(|n, _| {
                                !removals
                                    .iter()
                                    .any(|c| &c.node == n && c.through == head.version.0)
                            });
                            r.placement.recipients
                        } else {
                            Default::default()
                        };
                        let results = futures_util::stream::iter(recipients.into_keys())
                            .map(|target| {
                                let here = target == node;
                                async move {
                                    let state = if here {
                                        self.replica_state(cluster, reference, None).await
                                    } else {
                                        self.protected_rpc(
                                            &target,
                                            vault::READY,
                                            reference.clone(),
                                            Duration::from_secs(2),
                                        )
                                        .await
                                        .unwrap_or(vault::ReplicaState::Unavailable)
                                    };
                                    (target, state)
                                }
                            })
                            .buffer_unordered(8)
                            .collect::<Vec<_>>()
                            .await;
                        reply.replicas = results.into_iter().collect();
                    }
                    OperatorCommand::List | OperatorCommand::Library => {
                        self.migrate_local_records(cluster, &store, &local).await?;
                        reply = self
                            .catalog(
                                cluster,
                                Some((&store, &local)),
                                matches!(command, OperatorCommand::Library),
                            )
                            .await?;
                    }
                    OperatorCommand::ReviewGrant {
                        reference,
                        revision,
                        grant,
                        revoke,
                    } => {
                        if grant.operation == vault::HUMAN_REVEAL {
                            return Err(Error::Denied);
                        }
                        let (approve, edit) = if revoke {
                            (None, Some(vault::ItemEdit::Revoke(grant)))
                        } else {
                            (Some(grant), None)
                        };
                        self.update(
                            cluster,
                            &cluster_id,
                            &node,
                            &store,
                            &reference,
                            Some(revision),
                            approve,
                            edit,
                        )
                        .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::Grant { reference, grant } => {
                        if grant.operation == vault::HUMAN_REVEAL {
                            return Err(Error::Denied);
                        }
                        self.update(
                            cluster,
                            &cluster_id,
                            &node,
                            &store,
                            &reference,
                            None,
                            Some(grant),
                            None,
                        )
                        .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::Edit { reference, change } => {
                        self.update(
                            cluster,
                            &cluster_id,
                            &node,
                            &store,
                            &reference,
                            None,
                            None,
                            Some(change),
                        )
                        .await?;
                        reply.reference = Some(reference);
                    }
                    OperatorCommand::Delete { reference } => {
                        // The operator can revoke even when no credential holder is online.
                        let entry = cluster
                            .kv_get_authoritative_async(&reference.key())
                            .await
                            .map_err(|_| Error::Stale)?
                            .value
                            .ok_or(Error::Stale)?;
                        authority::publish(
                            cluster,
                            &cluster_id,
                            &reference,
                            &entry,
                            &store.signer()?,
                            None,
                        )
                        .await?;
                        store.purge(&reference)?;
                    }
                    OperatorCommand::Sync { reference, target } => {
                        self.sync(cluster, &cluster_id, &node, reference, target, &store)
                            .await?;
                    }
                    OperatorCommand::AuthenticateForeground
                    | OperatorCommand::Lock
                    | OperatorCommand::UnlockExternal { .. }
                    | OperatorCommand::VerifyLocal
                    | OperatorCommand::EnableUnlock { .. }
                    | OperatorCommand::DisableUnlock { .. }
                    | OperatorCommand::Unlock => unreachable!(),
                }
                if let Some((reference, operation)) = audit
                    && let Some(reference) = reference.or_else(|| reply.reference.clone())
                {
                    store
                        .audit(&vault::records::AuditEvent {
                            recipient_receipt: false,
                            time: crate::audit::now(),
                            reference,
                            origin: node.clone(),
                            executor: node.clone(),
                            workload: "operator".into(),
                            operation: operation.into(),
                            outcome: "completed".into(),
                            invocation: Id::generate(),
                        })
                        .map_err(|_| Error::UnknownOutcome)?;
                }
                if activate {
                    let mut live = self.live.lock().map_err(|_| Error::Storage)?;
                    if self.unlock_epoch.load(std::sync::atomic::Ordering::Acquire) == epoch
                        && (connect_provider || !live.store.is_unlocked())
                    {
                        live.store = store;
                        live.last_use = Instant::now();
                        self.wake.notify_one();
                        self.unlocked.notify_one();
                        reply.foreground = foreground;
                        if reply.execution_unlocked.is_some() {
                            reply.execution_unlocked = Some(true);
                        }
                    }
                }
                reply.node.get_or_insert(node);
                reply.recipient.get_or_insert(local);
            }
        }
        Ok(reply)
    }

    pub(super) async fn update(
        &self,
        cluster: &dyn ClusterAccess,
        cluster_id: &Id,
        node: &Id,
        store: &ReplicaStore,
        reference: &ItemRef,
        expected_revision: Option<u64>,
        grant: Option<crate::UseGrant>,
        edit: Option<vault::ItemEdit>,
    ) -> Result<()> {
        use vault::ItemEdit;
        if let Some(ItemEdit::Revoke(_) | ItemEdit::Remove { .. }) = &edit {
            let (head, r, _) = authority::policy_state(cluster, cluster_id, reference).await?;
            let r = r.ok_or(Error::Denied)?;
            if expected_revision.is_some_and(|v| v != crate::withdrawal::effect_epoch(&head, &r)) {
                return Err(Error::ReviewChanged);
            }
            if let Some(p) = &r.withdrawal {
                let signer = store.signer()?;
                if ring::signature::KeyPair::public_key(&signer).as_ref() != reference.owner_key {
                    return Err(Error::Denied);
                }
                let id = match &edit {
                    Some(ItemEdit::Revoke(g)) => {
                        let tag = crate::withdrawal::grant_tag(&signer, &r.placement, g)?;
                        let matched = p.grants.iter().find(|s| s.tag == tag).map(|s| s.id.clone());
                        let id = if matched.is_none() && expected_revision.is_none() {
                            store
                                .owner_directory(&r)?
                                .and_then(|d| {
                                    d.grants.into_iter().find(|old| same_grant(&old.grant, g))
                                })
                                .map(|old| old.id)
                        } else {
                            matched
                        };
                        id
                    }
                    Some(ItemEdit::Remove { node }) => p.replicas.get(node).cloned(),
                    _ => unreachable!(),
                }
                .ok_or(Error::ReviewChanged)?;
                let local = self.signed_recipient(store, cluster_id, node)?;
                crate::withdrawal::withdraw(
                    cluster,
                    &r,
                    &head,
                    &id,
                    node,
                    &local.member_key,
                    &signer,
                )
                .await?;
                self.wake.notify_one();
                return Ok(());
            }
        }
        let source = grant
            .as_ref()
            .map(|g| g.source.member().ok_or(Error::Denied))
            .transpose()?;
        let expected_revision = match &edit {
            Some(ItemEdit::SetProviderSharing { revision, .. }) => Some(*revision),
            _ => expected_revision,
        };
        let (predecessor, current) =
            authority::resolve(cluster, cluster_id, reference, node, source).await?;
        if expected_revision
            .is_some_and(|r| r != crate::withdrawal::effect_epoch(&predecessor, &current))
        {
            return Err(Error::ReviewChanged);
        }
        let signer = store.signer()?;
        if ring::signature::KeyPair::public_key(&signer).as_ref() != reference.owner_key {
            return Err(Error::Denied);
        }
        let mut item = store.item(node, &current)?;
        // Removing cluster use only withdraws permits. It must work even when
        // the OAuth refresh slot needs reconnection or is being refreshed.
        if matches!(&edit, Some(ItemEdit::SetProviderSharing { scopes, .. }) if scopes.is_empty())
            && let Some(policy) = &current.withdrawal
        {
            let mut permits = Vec::new();
            for grant in item
                .grants
                .iter()
                .filter(|g| matches!(g.source, vault::GrantSource::Cluster { .. }))
            {
                let tag = crate::withdrawal::grant_tag(&signer, &current.placement, grant)?;
                let permit = policy
                    .grants
                    .iter()
                    .find(|p| p.tag == tag)
                    .ok_or(Error::ReviewChanged)?;
                permits.push(permit.id.clone());
            }
            return crate::withdrawal::withdraw_many(
                cluster,
                &current,
                &predecessor,
                &permits,
                node,
                &current.placement.recipients[node].member_key,
                &signer,
            )
            .await;
        }
        if item.module_owner.is_some() && matches!(edit, Some(ItemEdit::Rotate(_))) {
            return Err(Error::Denied);
        }
        let mut prior_token = None;
        if current.renewal.is_some() && !matches!(&edit, Some(ItemEdit::Rotate(_))) {
            match self
                .effective_token(
                    cluster,
                    reference,
                    node,
                    &predecessor,
                    &current,
                    Some(store),
                )
                .await
            {
                Ok((slot, value)) => {
                    item.value = value;
                    prior_token = Some(slot);
                }
                Err(Error::RefreshPending | Error::Unavailable)
                    if matches!(&edit, Some(ItemEdit::Revoke(_) | ItemEdit::Remove { .. })) =>
                {
                    item.value = crate::SecretValue::new(String::new());
                }
                Err(error) => return Err(error),
            }
        }
        let mut placement = current.placement.clone();
        match (grant, edit) {
            (None, Some(ItemEdit::SetProviderSharing { scopes, .. })) => {
                crate::provider::set_cluster_sharing(&mut item, cluster_id, scopes)?;
            }
            (Some(grant), None) => {
                if !crate::records::permits_operation(&item, &grant) {
                    return Err(Error::Denied);
                }
                item.grants.retain(|g| !same_grant(g, &grant));
                item.grants.insert(grant);
            }
            (None, Some(ItemEdit::Revoke(grant))) => {
                item.grants.retain(|g| !same_grant(g, &grant));
            }
            (None, Some(ItemEdit::Approve { node, recipient })) => {
                placement.recipients.insert(node, recipient);
            }
            (None, Some(ItemEdit::Remove { node: target })) if &target != node => {
                placement.recipients.remove(&target);
            }
            (None, Some(edit)) => crate::records::edit_value(&mut item, edit)?,
            _ => return Err(Error::Invalid),
        }
        authority::validate_recipients(cluster, cluster_id, &placement.recipients).await?;
        placement.revision = predecessor.version.0.checked_add(1).ok_or(Error::Stale)?;
        let (next, envelope) = store.encrypt_owned(&placement, &item, Some(&current))?;
        store.accept(node, &next, &envelope)?;
        authority::publish_with_renewal(
            cluster,
            cluster_id,
            reference,
            &predecessor,
            &signer,
            Some(next),
            prior_token.as_ref(),
        )
        .await
    }

    async fn sync(
        &self,
        cluster: &dyn ClusterAccess,
        cluster_id: &Id,
        node: &Id,
        reference: ItemRef,
        target: Id,
        store: &ReplicaStore,
    ) -> Result<()> {
        let (_, revision) = authority::resolve(cluster, cluster_id, &reference, node, None).await?;
        let recipient = revision
            .placement
            .recipients
            .get(&target)
            .ok_or(Error::InvalidRecipient)?;
        let (_, latest) = authority::resolve(
            cluster,
            cluster_id,
            &reference,
            node,
            Some((&target, &recipient.member_key)),
        )
        .await?;
        if latest != revision {
            return Err(Error::Stale);
        }
        store.reconcile_floor(node, &revision)?;
        let transfer = Transfer {
            reference,
            envelope: store.envelope(&revision)?,
        };
        let ack: [u8; 32] = self
            .protected_rpc(&target, vault::REPLICA, transfer, Duration::from_secs(15))
            .await?;
        if ack != revision.ciphertext_digest {
            return Err(Error::Stale);
        }
        Ok(())
    }

    async fn receive(&self, ctx: &mut ServiceContext, transfer: Transfer) -> Result<[u8; 32]> {
        if ctx.routed_protection() != Some(RoutedSessionProtection::Aead) {
            return Err(Error::Denied);
        }
        let (peer, member_key) = ctx.signer.cluster_identity().ok_or(Error::Denied)?;
        let peer = Id::new(peer).map_err(|_| Error::Denied)?;
        let (cluster_id, node) = self.local_ids()?;
        let cluster = ctx.cluster.as_deref().ok_or(Error::Stale)?;
        let (_, revision) = authority::resolve(
            cluster,
            &cluster_id,
            &transfer.reference,
            &node,
            Some((&peer, member_key)),
        )
        .await?;
        if !revision
            .placement
            .recipients
            .get(&peer)
            .is_some_and(|r| r.member_key == member_key)
        {
            return Err(Error::Denied);
        }
        let mut live = self.live.lock().map_err(|_| Error::Storage)?;
        live.store.check_enrollment(
            &cluster_id,
            &node,
            &revision.placement.recipients[&node].member_key,
        )?;
        live.store.accept(&node, &revision, &transfer.envelope)?;
        live.last_use = Instant::now();
        Ok(revision.ciphertext_digest)
    }
}

impl Service for VaultService {
    fn name(&self) -> &'static str {
        "vault"
    }
    fn routes(&self) -> &'static [&'static str] {
        &[
            vault::withdrawal::INSTALL,
            vault::CATALOG,
            vault::provider::BINDING_STATUS,
            vault::provider::CHAT_ACCESS,
            vault::provider::HOLDER_CHAT_ACCESS,
            vault::unlock::INFO,
            vault::FOREGROUND,
            vault::CHALLENGE,
            vault::MANAGE,
            vault::REPLICA,
            vault::USE,
            vault::ACTIONS,
            vault::READY,
            vault::ENROLLMENT,
            vault::WRITER_APPROVE,
            vault::WRITER_PROTOCOL,
            vault::VERIFY_PROVIDER,
            vault::AUDIT_QUERY,
            vault::FETCH_RENEWAL,
            vault::FETCH,
            vault::FORWARD,
            vault::records::READY_RECORD,
            vault::records::FORWARD_RECORD,
            vault::records::RECONCILE,
            vault::CONFIRM,
        ]
    }
    fn route_categories(&self) -> Vec<ServiceRoute> {
        self.routes()
            .iter()
            .map(|&route| {
                let auth = match route {
                    vault::USE | vault::ACTIONS => "component",
                    vault::CATALOG
                    | vault::provider::CHAT_ACCESS
                    | vault::provider::BINDING_STATUS
                    | vault::unlock::INFO
                    | vault::FOREGROUND
                    | vault::CHALLENGE
                    | vault::MANAGE => "local-command",
                    _ => "cluster-member",
                };
                let descriptor = ServiceRoute::new(route, self.name());
                let descriptor = match route {
                    vault::USE => descriptor.require_capability("use"),
                    vault::ACTIONS => descriptor.require_capability("actions"),
                    _ => descriptor,
                };
                descriptor
                    .with_auth_scope(auth)
                    .require_exact_member_identity()
                    .with_concurrency_limit(if route == vault::MANAGE { 2 } else { 16 })
            })
            .collect()
    }
    fn handle(&self, mut ctx: ServiceContext, request: ObjectRpcRequest) -> ServiceFuture<'_> {
        Box::pin(async move {
            match request.route.as_str() {
                vault::withdrawal::INSTALL
                    if ctx.routed_protection() == Some(RoutedSessionProtection::Aead)
                        && ctx.signer.cluster_identity().is_some() =>
                {
                    let packet: crate::withdrawal::Packet = ctx
                        .decode_request_body_bounded(&request, MAX_COMMAND)
                        .await?;
                    let cluster = ctx.require_cluster(&request.route)?;
                    let epoch = self.accept_directory(cluster.as_ref(), packet).await?;
                    ctx.respond_value(&request.route, epoch)?;
                }

                vault::CATALOG if ctx.signer.is_local() => {
                    let _: () = ctx.decode_request_body_bounded(&request, 64).await?;
                    let cluster = ctx.require_cluster(&request.route)?;
                    let reply = self.catalog(cluster.as_ref(), None, false).await?;
                    ctx.respond_value(&request.route, reply)?;
                }
                vault::provider::CHAT_ACCESS if ctx.signer.is_local() => {
                    let scope: vault::provider::ChatScope = ctx.decode_request_body_bounded(&request, 16 * 1024).await?;
                    let cluster = ctx.require_cluster(&request.route)?;
                    let status = self.chat_access(cluster.as_ref(), scope).await.unwrap_or(vault::provider::ChatAccess::Unavailable);
                    ctx.respond_value(&request.route, status)?;
                }
                vault::provider::BINDING_STATUS if ctx.signer.is_local() => {
                    let refs: Vec<ItemRef> =
                        ctx.decode_request_body_bounded(&request, 64 * 1024).await?;
                    let cluster = ctx.require_cluster(&request.route)?;
                    let (id, _) = self.local_ids()?;
                    let statuses = authority::binding_status(cluster.as_ref(), &id, &refs).await?;
                    ctx.respond_value(&request.route, statuses)?;
                }
                vault::unlock::INFO if ctx.signer.is_local() => {
                    let (): () = ctx.decode_request_body_bounded(&request, 32).await?;
                    let store = ReplicaStore::new(&self.data);
                    let info = match store.unlock_policy() {
                        Ok(p) => p,
                        Err(Error::NotInitialized) => None,
                        Err(e) => return Err(e.into()),
                    };
                    ctx.respond_value(&request.route, info)?;
                }
                vault::FOREGROUND if ctx.signer.is_local() => {
                    let call = ctx
                        .decode_request_body_bounded(&request, MAX_COMMAND)
                        .await?;
                    let cluster = ctx.require_cluster(&request.route)?;
                    let reply = self.foreground_use(cluster.as_ref(), call).await?;
                    ctx.respond_value(&request.route, serde_bytes::ByteBuf::from(reply))?;
                }
                vault::CHALLENGE if ctx.signer.is_local() => {
                    let nonce = ctx.decode_request_body_bounded(&request, 256).await?;
                    ctx.respond_value(&request.route, self.challenge(nonce)?)?;
                }
                vault::MANAGE if ctx.signer.is_local() => {
                    let sealed = ctx
                        .decode_request_body_bounded(&request, 12 * 1024 * 1024)
                        .await?;
                    let reply = self.manage(&mut ctx, self.unseal(sealed)?).await?;
                    ctx.respond_value(&request.route, serde_bytes::ByteBuf::from(reply))?;
                }
                vault::ACTIONS if ctx.component_caller() == Some(vault::MODEL_HOST) => {
                    let actor = ctx.decode_request_body_bounded(&request, 4096).await?;
                    let cluster = self.cluster.as_ref().ok_or(Error::Stale)?;
                    let menu = self.record_menu(cluster.as_ref(), actor).await?;
                    ctx.respond_value(&request.route, menu)?;
                }
                vault::USE if ctx.component_caller().is_some() => {
                    let input: vault::UseRequest = ctx
                        .decode_request_body_bounded(&request, MAX_COMMAND)
                        .await?;
                    let cluster = self.cluster.as_ref().ok_or(Error::Stale)?;
                    let receipt = match &input.action {
                        vault::VaultAction::Record { invocation, .. } => Some(invocation.clone()),
                        _ => None,
                    };
                    let value = self
                        .use_local(
                            cluster.as_ref(),
                            ctx.component_caller().ok_or(Error::Denied)?,
                            input,
                        )
                        .await;
                    let value = match value {
                        Err(Error::RecordUnknown(id)) => {
                            serde_json::json!({"receipt":id,"outcome":"unknown"})
                        }
                        Err(error) if receipt.is_some() => {
                            serde_json::json!({"receipt":receipt,"outcome":"failed","error":error.to_string()})
                        }
                        other => other?,
                    };
                    ctx.respond_value(&request.route, value)?;
                }
                vault::AUDIT_QUERY
                | vault::FETCH_RENEWAL
                | vault::WRITER_APPROVE
                | vault::ENROLLMENT
                | vault::WRITER_PROTOCOL
                | vault::provider::HOLDER_CHAT_ACCESS
                | vault::VERIFY_PROVIDER
                | vault::FETCH
                | vault::READY
                | vault::CONFIRM
                | vault::records::RECONCILE
                | vault::records::READY_RECORD
                | vault::records::FORWARD_RECORD
                | vault::FORWARD
                    if ctx.routed_protection() == Some(RoutedSessionProtection::Aead) =>
                {
                    let (id, key) = ctx.signer.cluster_identity().ok_or(Error::Denied)?;
                    let peer = Id::new(id).map_err(|_| Error::Denied)?;
                    let key = key.to_owned();
                    let cluster = ctx.require_cluster(&request.route)?;
                    match request.route.as_str() {
                        vault::records::RECONCILE => {
                            let q = ctx.decode_request_body_bounded(&request, 4096).await?;
                            let status = self
                                .reconcile_peer(cluster.as_ref(), q, &peer, &key)
                                .await?;
                            ctx.respond_value(&request.route, status)?;
                        }
                        vault::AUDIT_QUERY => {
                            let audit = ctx.decode_request_body_bounded(&request, 4096).await?;
                            let rows = self
                                .peer_audit(cluster.as_ref(), audit, &peer, &key)
                                .await?;
                            ctx.respond_value(&request.route, rows)?;
                        }
                        vault::ENROLLMENT => {
                            let requested: Id =
                                ctx.decode_request_body_bounded(&request, 256).await?;
                            let candidate = self
                                .enrollment_for_peer(cluster.as_ref(), &requested, &peer, &key)
                                .await?;
                            ctx.respond_value(&request.route, candidate)?;
                        }
                        vault::WRITER_APPROVE => {
                            let query = ctx.decode_request_body_bounded(&request, 4096).await?;
                            let vote = self
                                .confirm_writer_upgrade(cluster.as_ref(), &peer, &key, query)
                                .await?;
                            ctx.respond_value(&request.route, vote)?;
                        }
                        vault::WRITER_PROTOCOL => {
                            let (): () = ctx.decode_request_body_bounded(&request, 128).await?;
                            let (id, node) = self.local_ids()?;
                            ctx.respond_value(
                                &request.route,
                                (id, node, sinomo_core::kv::RaftWriterProtocol::VaultV1),
                            )?;
                        }
                        vault::provider::HOLDER_CHAT_ACCESS => {
                            let scope = ctx.decode_request_body_bounded(&request, 16384).await?;
                            let provider = self.holder_chat_access(cluster.as_ref(), &scope, &peer, &key).await?;
                            ctx.respond_value(&request.route, provider)?;
                        }
                        vault::VERIFY_PROVIDER => {
                            let verification =
                                ctx.decode_request_body_bounded(&request, 4096).await?;
                            let result = self
                                .verify_provider_binding(
                                    cluster.as_ref(),
                                    &verification,
                                    Some((&peer, &key)),
                                    None,
                                )
                                .await?;
                            ctx.respond_value(&request.route, result)?;
                        }
                        vault::FETCH_RENEWAL => {
                            let reference = ctx.decode_request_body_bounded(&request, 4096).await?;
                            let bytes = self
                                .fetch_renewal(cluster.as_ref(), &reference, &peer, &key)
                                .await?;
                            ctx.respond_value(&request.route, bytes)?;
                        }
                        vault::FETCH => {
                            let reference = ctx.decode_request_body_bounded(&request, 4096).await?;
                            let envelope = self
                                .fetch(cluster.as_ref(), &reference, &peer, &key)
                                .await?;
                            ctx.respond_value(&request.route, envelope)?;
                        }
                        vault::READY | vault::records::READY_RECORD => {
                            let reference = ctx.decode_request_body_bounded(&request, 4096).await?;
                            let ready = self
                                .replica_state(cluster.as_ref(), &reference, Some((&peer, &key)))
                                .await;
                            ctx.respond_value(&request.route, ready)?;
                        }
                        vault::CONFIRM => {
                            let confirmation =
                                ctx.decode_request_body_bounded(&request, 4096).await?;
                            ctx.respond_value(
                                &request.route,
                                self.confirm(confirmation, &peer, &key)?,
                            )?;
                        }
                        _ => {
                            let input: vault::ForwardUse = ctx
                                .decode_request_body_bounded(&request, MAX_COMMAND)
                                .await?;
                            if request.route == vault::records::FORWARD_RECORD
                                && !matches!(
                                    input.request.action,
                                    vault::VaultAction::Record { .. }
                                )
                            {
                                return Err(Error::Invalid.into());
                            }
                            let result = self.forwarded(cluster.as_ref(), &peer, &key, input).await;
                            ctx.respond_value(&request.route, result)?;
                        }
                    }
                }
                vault::REPLICA
                    if ctx.routed_protection() == Some(RoutedSessionProtection::Aead) =>
                {
                    let transfer = ctx
                        .decode_request_body_bounded(&request, MAX_COMMAND)
                        .await?;
                    let digest = self.receive(&mut ctx, transfer).await?;
                    ctx.respond_value(&request.route, digest)?;
                }
                _ => return Err(Error::Denied.into()),
            }
            Ok(ServiceDisposition::Continue)
        })
    }
}

#[cfg(test)]
pub(crate) fn renewal_test_service(
    data: SinomoDataDir,
    store: ReplicaStore,
    refresher: Arc<crate::CredentialRefresher>,
) -> VaultService {
    struct NoEffects;
    impl vault::CredentialEffects for NoEffects {
        fn execute<'a>(
            &'a self,
            _: &'a vault::EffectIdentity,
            _: &'a vault::VaultAction,
            _: &'a crate::SecretValue,
        ) -> vault::CredentialEffectFuture<'a> {
            Box::pin(async { Err(vault::CredentialEffectError::Invalid) })
        }
        fn invalidate(&self, _: Option<&ItemRef>, _: Option<u64>) {}
    }
    VaultService {
        unlock_epoch: Default::default(),
        foreground: Default::default(),
        executor: Arc::new(NoEffects),
        refresher,
        cluster: None,
        unlocked: Arc::default(),
        wake: Arc::default(),
        changes: tokio::sync::watch::channel(0).0,
        pending: Default::default(),
        data,
        live: Arc::new(Mutex::new(LiveReplica {
            store,
            last_use: Instant::now(),
        })),
        challenges: Default::default(),
        transport: None,
    }
}

struct Foreground {
    key: Arc<vault::channel::SessionKey>,
    high: u64,
    seen: u128,
    created: Instant,
    last_use: Instant,
}
impl Foreground {
    fn valid(&self) -> bool {
        self.created.elapsed() < Duration::from_secs(8 * 3600)
            && self.last_use.elapsed() < IDLE_LOCK
    }
    fn record(&mut self, seq: u64) -> Result<()> {
        if seq == 0 {
            return Err(Error::Denied);
        }
        if seq > self.high {
            self.seen = self
                .seen
                .checked_shl(u32::try_from(seq - self.high).unwrap_or(u32::MAX))
                .unwrap_or(0);
            self.high = seq;
        }
        let distance = self.high - seq;
        if distance >= 128 || self.seen & (1u128 << distance) != 0 {
            return Err(Error::Denied);
        }
        self.seen |= 1u128 << distance;
        self.last_use = Instant::now();
        Ok(())
    }
}
impl VaultService {
    fn open_foreground(&self) -> Result<vault::ForegroundTicket> {
        let mut all = self.foreground.lock().map_err(|_| Error::Storage)?;
        all.retain(|_, entry| entry.valid());
        if all.len() >= 64 {
            return Err(Error::Unavailable);
        }
        let key = Arc::new(vault::channel::SessionKey::generate().map_err(|_| Error::Crypto)?);
        let ticket = vault::ForegroundTicket {
            id: Id::generate(),
            key: key.encode(),
        };
        all.insert(
            ticket.id.clone(),
            Foreground {
                key,
                high: 0,
                seen: 0,
                created: Instant::now(),
                last_use: Instant::now(),
            },
        );
        Ok(ticket)
    }
    async fn foreground_use(
        &self,
        cluster: &dyn ClusterAccess,
        call: vault::ForegroundCall,
    ) -> Result<Vec<u8>> {
        let (request, key) = {
            let mut tickets = self.foreground.lock().map_err(|_| Error::Storage)?;
            tickets.retain(|_, entry| entry.valid());
            let session = tickets.get_mut(&call.ticket).ok_or(Error::Denied)?;
            let bytes = session
                .key
                .open(&call.ticket, call.sequence, false, &call.sealed)
                .map_err(|_| Error::Denied)?;
            let input: vault::UseRequest =
                serde_json::from_slice(&bytes).map_err(|_| Error::Invalid)?;
            if input.agent.is_some() {
                return Err(Error::Denied);
            }
            session.record(call.sequence)?;
            (input, session.key.clone())
        };
        let result = self
            .use_local(cluster, vault::FOREGROUND_HOST, request)
            .await;
        key.seal(
            &call.ticket,
            call.sequence,
            true,
            &serde_json::to_vec(&result.map_err(|e| e.to_string())).map_err(|_| Error::Invalid)?,
        )
        .map_err(|_| Error::Crypto)
    }
}

pub(super) fn same_grant(a: &crate::UseGrant, b: &crate::UseGrant) -> bool {
    a.source == b.source
        && a.workload == b.workload
        && a.operation == b.operation
        && a.destination == b.destination
}

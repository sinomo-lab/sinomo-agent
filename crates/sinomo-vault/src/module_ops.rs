use crate::{
    Error, Item, ItemRef, Placement, Recipient, ReplicaStore, Result, SecretValue, UseGrant,
    authority::{self, ItemRefExt},
    module_bridge::BoundInvocation,
    service::VaultService,
    store::modules::Permit,
};
use sinomo_api::vault::{self, ModuleOwner, RenewalProtocol};
use sinomo_core::node::load_or_create_main_node_identity;
use sinomo_module_api::vault::{
    self as wire, ModuleSecretRequest as Request, ModuleSecretReply as Reply,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::collections::BTreeSet;
use zeroize::Zeroizing;

impl VaultService {
    pub(crate) async fn module_secret(
        &self,
        caller: &BoundInvocation,
        permit: Permit,
        request: Request,
    ) -> Result<Reply> {
        let cluster = self.cluster.as_ref().ok_or(Error::Stale)?.as_ref();
        let (cluster_id, node) = self.local_ids()?;
        let identity =
            load_or_create_main_node_identity(&self.data.root()).map_err(|_| Error::Crypto)?;
        let member_key = identity.public_key.clone();
        let checked =
            |store: &ReplicaStore| store.check_enrollment(&cluster_id, &node, &member_key);
        if matches!(&request, Request::Recipient) {
            let live = self.live.lock().map_err(|_| Error::Storage)?;
            checked(&live.store)?;
            return Ok(Reply::Recipient {
                key: live.store.public_key()?,
                namespace: permit.namespace.to_string(),
            });
        }
        let (name, create) = match &request {
            Request::PutPrivate { name, .. } | Request::ConnectFirebase { name, .. } => {
                (name, true)
            }
            Request::Retire { name } | Request::ReadPrivate { name } => (name, false),
            Request::UseFirebase {
                name,
                reference,
                site,
                action,
                expected_release,
                version,
                confirm_site,
            } => {
                let supplied = ItemRef::parse(reference).ok_or(Error::Invalid)?;
                // A restore preserves the module's private slot name and replaces
                // its public reference. Grants and site ownership are checked on
                // the currently mapped item, including on the replacement node.
                let reference = if let Some(name) = name {
                    let live = self.live.lock().map_err(|_| Error::Storage)?;
                    match live.store.module_reference(&permit.namespace, name, false) {
                        Ok(current) => current,
                        Err(Error::Denied) => supplied,
                        Err(error) => return Err(error),
                    }
                } else {
                    supplied
                };
                let action = vault::VaultAction::Firebase {
                    endpoint: site.destination().ok_or(Error::Invalid)?,
                    site: site.clone(),
                    action: *action,
                    expected_release: expected_release.clone(),
                    version: version.clone(),
                    confirm_site: confirm_site.clone(),
                };
                return self
                    .use_local(
                        cluster,
                        &permit.principal(),
                        vault::UseRequest {
                            participant: None,
                            reference,
                            agent: None,
                            action,
                        },
                    )
                    .await
                    .map(Reply::Firebase);
            }
            Request::Recipient => unreachable!(),
        };
        let reference = {
            let live = self.live.lock().map_err(|_| Error::Storage)?;
            checked(&live.store)?;
            live.store
                .module_reference(&permit.namespace, name, create)?
        };
        let entry = cluster
            .kv_get_authoritative_async(&reference.key())
            .await
            .map_err(|_| Error::Stale)?
            .value;
        let predecessor = match entry {
            Some(e) => e,
            None if create => authority::reserve(cluster, &reference).await?,
            None => return Err(Error::Denied),
        };
        if matches!(&request, Request::Retire { .. })
            && predecessor.version.0 > 1
            && authority::is_tombstone(&predecessor, &cluster_id, &reference)?
        {
            return Ok(Reply::Retired);
        }
        let current = if predecessor.version.0 > 1 {
            let (head, rev) =
                authority::resolve(cluster, &cluster_id, &reference, &node, None).await?;
            if head != predecessor {
                return Err(Error::Stale);
            }
            let live = self.live.lock().map_err(|_| Error::Storage)?;
            let item = live.store.item(&node, &rev)?;
            if item
                .module_owner
                .as_ref()
                .is_none_or(|o| o.namespace != permit.namespace || o.module != permit.module)
            {
                return Err(Error::Denied);
            }
            Some((rev, item))
        } else {
            None
        };
        if caller.authorize(self)? != permit {
            return Err(Error::Denied);
        }
        let signer = {
            let live = self.live.lock().map_err(|_| Error::Storage)?;
            checked(&live.store)?;
            live.store.signer()?
        };
        match request {
            Request::ReadPrivate { .. } => {
                let (rev, item) = current.ok_or(Error::Denied)?;
                let key = item
                    .module_owner
                    .as_ref()
                    .and_then(|o| o.isolated_recipient.as_ref())
                    .ok_or(Error::Denied)?;
                if item.renewal.is_some() || Some(key) != permit.recipient.as_ref() {
                    return Err(Error::Denied);
                }
                let recipient: age::x25519::Recipient =
                    key.parse().map_err(|_| Error::InvalidRecipient)?;
                let value = Zeroizing::new(
                    STANDARD
                        .decode(item.value.expose_secret())
                        .map_err(|_| Error::Invalid)?,
                );
                let sealed = if item
                    .module_owner
                    .as_ref()
                    .is_some_and(|o| o.recovery_sealed)
                {
                    value.to_vec()
                } else {
                    age::encrypt(&recipient, &value).map_err(|_| Error::Crypto)?
                };
                let (final_head, _) =
                    authority::resolve(cluster, &cluster_id, &reference, &node, None).await?;
                if final_head != predecessor || rev.placement.revision != predecessor.version.0 {
                    return Err(Error::Stale);
                }
                if caller.authorize(self)? != permit {
                    return Err(Error::Denied);
                }
                Ok(Reply::Encrypted(sealed))
            }
            Request::Retire { .. } => {
                current.ok_or(Error::Denied)?;
                authority::publish(
                    cluster,
                    &cluster_id,
                    &reference,
                    &predecessor,
                    &signer,
                    None,
                )
                .await?;
                self.wake.notify_one();
                Ok(Reply::Retired)
            }
            Request::ConnectFirebase {
                ref name,
                ref envelope,
                ..
            }
            | Request::PutPrivate {
                ref name,
                ref envelope,
                ..
            } => {
                let plaintext = {
                    let live = self.live.lock().map_err(|_| Error::Storage)?;
                    checked(&live.store)?;
                    live.store.open_module_input(envelope)?
                };
                let protected: wire::PrivateInput =
                    serde_json::from_slice(&plaintext).map_err(|_| Error::Invalid)?;
                if protected.module != permit.module
                    || protected.namespace != permit.namespace.as_str()
                    || protected.name != *name
                {
                    return Err(Error::Denied);
                }
                let expected = protected.expected_revision;
                let value = match (&request, protected.value) {
                    (
                        Request::ConnectFirebase { site, actions, .. },
                        wire::InputValue::FirebaseCode {
                            proof,
                            code,
                            client_secret,
                        },
                    ) => {
                        if permit.module != "module.google-cloud"
                            || site.owner != format!("cluster-{cluster_id}")
                            || code.len() > 4096
                        {
                            return Err(Error::Denied);
                        }
                        let proof: wire::FirebaseProof = {
                            let replica = self.live.lock().map_err(|_| Error::Storage)?;
                            let bytes = replica.store.open_module_input(&proof)?;
                            let input: wire::PrivateInput =
                                serde_json::from_slice(&bytes).map_err(|_| Error::Invalid)?;
                            if input.module != permit.module
                                || input.namespace != permit.namespace.as_str()
                                || input.name != *name
                            {
                                return Err(Error::Denied);
                            }
                            let wire::InputValue::FirebaseProof(proof) = input.value else {
                                return Err(Error::Invalid);
                            };
                            let now = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map_err(|_| Error::Stale)?
                                .as_millis();
                            if proof.site != *site
                                || proof.actions != *actions
                                || proof.expires_ms <= 0
                                || proof.expires_ms as u128 <= now
                            {
                                return Err(Error::Denied);
                            }
                            replica
                                .store
                                .consume_module_challenge(&permit.namespace, name)?;
                            proof
                        };
                        if caller.authorize(self)? != permit {
                            return Err(Error::Denied);
                        }
                        let credential = self
                            .executor
                            .redeem_firebase(&proof, &code, client_secret.as_deref())
                            .await
                            .map_err(crate::renewal::effect_error)?;
                        let tokens = serde_json::from_str(credential.expose_secret())
                            .map_err(|_| Error::Invalid)?;
                        wire::InputValue::Firebase {
                            site: site.clone(),
                            actions: actions.clone(),
                            tokens,
                        }
                    }
                    (_, value) => value,
                };
                let (value, renewal, grants, recipient) = match (&request, value) {
                    (Request::PutPrivate { .. }, wire::InputValue::Private(bytes)) => {
                        let key = permit.recipient.clone().ok_or(Error::Denied)?;
                        (
                            SecretValue::new(STANDARD.encode(Zeroizing::new(bytes).as_slice())),
                            None,
                            BTreeSet::new(),
                            Some(key),
                        )
                    }
                    (
                        Request::ConnectFirebase { site, actions, .. },
                        wire::InputValue::Firebase {
                            site: target,
                            actions: approved,
                            mut tokens,
                        },
                    ) => {
                        if permit.module != "module.google-cloud"
                            || *site != target
                            || actions != &approved
                            || !actions.contains(&wire::FirebaseAction::Inspect)
                            || target.owner != format!("cluster-{cluster_id}")
                        {
                            return Err(Error::Denied);
                        }
                        let grants = actions
                            .iter()
                            .map(|action| {
                                Ok(UseGrant {
                                    lifetime: Default::default(),
                                    source: sinomo_api::vault::GrantSource::node(
                                        node.clone(),
                                        member_key.clone(),
                                    ),
                                    workload: format!("component/{}", permit.principal()),
                                    operation: action.operation().into(),
                                    destination: site.destination().ok_or(Error::Invalid)?,
                                })
                            })
                            .collect::<Result<_>>()?;
                        if !tokens.is_object() {
                            return Err(Error::Invalid);
                        }
                        tokens["site"] = serde_json::to_value(site).map_err(|_| Error::Invalid)?;
                        tokens["actions"] =
                            serde_json::to_value(actions).map_err(|_| Error::Invalid)?;
                        let token = serde_json::to_string(&tokens).map_err(|_| Error::Invalid)?;
                        (
                            SecretValue::new(token),
                            Some(RenewalProtocol::GoogleCloud),
                            grants,
                            None,
                        )
                    }
                    _ => return Err(Error::Denied),
                };
                if expected != current.as_ref().map(|(r, _)| r.placement.revision) {
                    if let Some((rev, old)) = &current
                        && expected.is_none()
                        && old.renewal == renewal
                        && old.value.expose_secret() == value.expose_secret()
                        && old.grants == grants
                    {
                        return Ok(Reply::Stored {
                            reference: reference.encode(),
                            revision: rev.placement.revision,
                        });
                    }
                    return Err(Error::SourceChanged);
                }
                let owner = ModuleOwner {
                    recovery_sealed: false,
                    original_name: Some(name.clone()),
                    module: permit.module.clone(),
                    namespace: permit.namespace.clone(),
                    isolated_recipient: recipient,
                };
                let mut item = Item {
                    record: None,
                    module_owner: Some(owner),
                    label: name.clone(),
                    value,
                    grants,
                    renewal,
                };
                let mut placement = if let Some((rev, _)) = &current {
                    rev.placement.clone()
                } else {
                    let live = self.live.lock().map_err(|_| Error::Storage)?;
                    let mut local = Recipient {
                        wrapping_key: live.store.public_key()?,
                        member_key: member_key.clone(),
                        enrollment_signature: Vec::new(),
                    };
                    local.enrollment_signature = identity
                        .key_pair()
                        .map_err(|_| Error::Crypto)?
                        .sign(
                            &local
                                .enrollment_message(&cluster_id, &node)
                                .map_err(|_| Error::Invalid)?,
                        )
                        .as_ref()
                        .to_vec();
                    Placement {
                        item: reference.item.clone(),
                        owner_key: reference.owner_key,
                        cluster: cluster_id.clone(),
                        revision: 0,
                        recipients: [(node.clone(), local)].into(),
                    }
                };
                authority::validate_recipients(cluster, &cluster_id, &placement.recipients).await?;
                placement.revision = predecessor.version.0.checked_add(1).ok_or(Error::Stale)?;
                if let Some(policy) = current.as_ref().and_then(|(r, _)| r.withdrawal.as_ref()) {
                    let retired = crate::withdrawal::retired_module_grants(policy);
                    for grant in item.grants.clone() {
                        if retired
                            .contains(&crate::withdrawal::grant_tag(&signer, &placement, &grant)?)
                        {
                            item.grants.remove(&grant);
                        }
                    }
                }
                let (rev, envelope) = self
                    .live
                    .lock()
                    .map_err(|_| Error::Storage)?
                    .store
                    .encrypt_owned(&placement, &item, current.as_ref().map(|c| &c.0))?;
                if caller.authorize(self)? != permit {
                    return Err(Error::Denied);
                }
                {
                    let live = self.live.lock().map_err(|_| Error::Storage)?;
                    checked(&live.store)?;
                    live.store.accept(&node, &rev, &envelope)?;
                }
                let revision = rev.placement.revision;
                authority::publish(
                    cluster,
                    &cluster_id,
                    &reference,
                    &predecessor,
                    &signer,
                    Some(rev),
                )
                .await?;
                self.wake.notify_one();
                Ok(Reply::Stored {
                    reference: reference.encode(),
                    revision,
                })
            }
            _ => Err(Error::Invalid),
        }
    }
}

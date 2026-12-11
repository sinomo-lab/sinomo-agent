//! The account's opaque binding and the operator-approved provider use grants
//! become visible in the same quorum transaction.
use super::{
    Error, Item, ItemRef, Placement, ReplicaStore, Result,
    authority::{self, ItemRefExt},
    cutover::{self, PROVIDERS, at_revision},
    service::VaultService,
};
use sinomo_api::vault::{
    self, Recipient, RenewalProtocol,
    provider::{AccountExpectation, ProviderAccountTarget, ProviderCredential},
};
use sinomo_core::{
    ClusterMemberRecord,
    kv::{KvCompare, KvTxn, KvOp, KvTxnRequest, VAULT_WRITER_FLOOR_KEY, RaftWriterProtocol},
    node::cluster_member_key,
    service::ClusterAccess,
};
use serde_json::{Value, json};

mod login;

fn optional_text(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}
fn bind_document(
    doc: &mut Value,
    target: &ProviderAccountTarget,
    reference: &ItemRef,
    login_identity: Option<&str>,
) -> Result<()> {
    let body = doc
        .get_mut("value")
        .and_then(Value::as_object_mut)
        .ok_or(Error::Invalid)?;
    let rows = body
        .entry("accounts")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or(Error::Invalid)?;
    let encoded = reference.encode();
    let mut existing = None;
    for (index, row) in rows.iter().enumerate() {
        if row.get("api_key").is_some_and(|v| !v.is_null()) {
            return Err(Error::MissingBinding);
        }
        let (provider, account) = cutover::account_identity(row)?;
        if provider != target.provider && row["credential_ref"].as_str() == Some(&encoded) {
            return Err(Error::Denied);
        }
        if provider == target.provider
            && account == target.account
            && existing.replace(index).is_some()
        {
            return Err(Error::Invalid);
        }
    }
    let bound = match (&target.expected, existing) {
        (AccountExpectation::New, None) => {
            let mut row = json!({"provider":target.provider,"account":target.account,"enabled":true,"credential_ref":reference.encode()});
            if let Some(model) = &target.model {
                row["default_model"] =
                    sinomo_api::lm::normalize_model_id_for_provider(&target.provider, model).into();
            }
            if let Some(base) = &target.base {
                row["api_base_url"] = base.clone().into();
            }
            if !target.openrouter_upstreams.is_empty() {
                if target.provider != sinomo_api::lm::OPENROUTER_PROVIDER_ID {
                    return Err(Error::Invalid);
                }
                let providers = sinomo_api::lm::openrouter_upstreams(&target.openrouter_upstreams)
                    .map_err(|_| Error::Invalid)?;
                if !providers.is_empty() {
                    row["options"]["vendor_options"][sinomo_api::lm::OPENROUTER_ONLY] =
                        json!(json!(providers).to_string());
                }
            }
            rows.push(row);
            rows.last_mut().expect("just inserted account")
        }
        (AccountExpectation::Existing { reference: prior }, Some(i)) => {
            let row = &mut rows[i];
            if row["credential_ref"].as_str() != prior.as_deref()
                || optional_text(row["api_base_url"].as_str())
                    != optional_text(target.base.as_deref())
                || optional_text(row["default_model"].as_str())
                    != optional_text(target.model.as_deref())
            {
                return Err(Error::BindingChanged);
            }
            row["credential_ref"] = reference.encode().into();
            row
        }
        _ => return Err(Error::BindingChanged),
    };
    if let Some(digest) = login_identity {
        bound["login_identity"] = digest.into();
    } else if let Some(row) = bound.as_object_mut() {
        row.remove("login_identity");
    }
    doc["updated_at"] = sinomo_config::config_timestamp_now().into();
    Ok(())
}

pub(super) fn set_cluster_sharing(
    item: &mut crate::Item,
    cluster: &sinomo_core::Id,
    scopes: std::collections::BTreeSet<(String, String)>,
) -> Result<()> {
    if item.record.is_some() || item.module_owner.is_some() {
        return Err(Error::Denied);
    }
    let grants = vault::provider_grants_for_source(
        vault::GrantSource::Cluster {
            source_cluster: cluster.clone(),
        },
        scopes,
    );
    if grants
        .iter()
        .any(|g| !crate::records::permits_operation(item, g))
    {
        return Err(Error::Denied);
    }
    // Sharing changes the audience of an account. A configuration edit alone
    // cannot introduce a new destination for its credential.
    if grants.iter().any(|grant| {
        !vault::provider::destination_approved(&item.grants, &grant.operation, &grant.destination)
    }) {
        return Err(Error::UnapprovedProviderDestination);
    }
    item.grants
        .retain(|g| matches!(g.source, vault::GrantSource::Node { .. }));
    item.grants.extend(grants);
    Ok(())
}

impl VaultService {
    /// A read-only check for the model service on the authenticated requesting
    /// node. Execution independently checks the current grant at use time.
    pub(super) async fn holder_chat_access(
        &self,
        cluster: &dyn ClusterAccess,
        scope: &vault::provider::ChatScope,
        origin: &sinomo_core::Id,
        member_key: &str,
    ) -> Result<vault::provider::ChatAccess> {
        use ring::signature::KeyPair;
        use vault::provider::ChatAccess;
        let provider = scope
            .operation
            .strip_prefix("provider.")
            .and_then(|s| s.strip_suffix(".chat"))
            .ok_or(Error::Invalid)?;
        if !vault::provider::supports_operation(provider, &scope.operation) {
            return Err(Error::Invalid);
        }
        let (id, local) = self.local_ids()?;
        let (head, revision) = authority::resolve(
            cluster,
            &id,
            &scope.reference,
            &local,
            Some((origin, member_key)),
        )
        .await?;
        let (item, owned) = {
            let live = self.live.lock().map_err(|_| Error::Storage)?;
            live.store.check_enrollment(
                &id,
                &local,
                &revision.placement.recipients[&local].member_key,
            )?;
            (
                live.store.item(&local, &revision)?,
                live.store.signer()?.public_key().as_ref() == scope.reference.owner_key,
            )
        };
        let workload = format!("component/{}", vault::MODEL_HOST);
        if item.module_owner.is_none() {
            for grant in &item.grants {
                if crate::records::permits_use(
                    &id,
                    &item,
                    grant,
                    origin,
                    member_key,
                    &workload,
                    None,
                    &scope.operation,
                    &scope.destination,
                ) {
                    if let vault::records::GrantLifetime::Once(slot) = &grant.lifetime {
                        match crate::claims::available(
                            cluster,
                            &scope.reference,
                            &head,
                            &revision,
                            slot,
                        )
                        .await
                        {
                            Ok(_) => (),
                            Err(Error::Denied) => continue,
                            Err(e) => return Err(e),
                        }
                    }
                    return Ok(ChatAccess::Authorized);
                }
            }
        }
        Ok(ChatAccess::NeedsAccess {
            owner: owned.then_some(local),
        })
    }

    pub(super) async fn chat_access(
        &self,
        cluster: &dyn ClusterAccess,
        scope: vault::provider::ChatScope,
    ) -> Result<vault::provider::ChatAccess> {
        use vault::provider::ChatAccess;
        let provider = scope
            .operation
            .strip_prefix("provider.")
            .and_then(|s| s.strip_suffix(".chat"))
            .ok_or(Error::Invalid)?;
        if !vault::provider::supports_operation(provider, &scope.operation) {
            return Err(Error::Invalid);
        }
        let (id, local) = self.local_ids()?;
        let key = sinomo_core::node::load_main_node_identity(&self.data.root())
            .map_err(|_| Error::Crypto)?
            .public_key;
        let revision = match authority::current_binding(cluster, &id, &scope.reference).await {
            Ok(Some(revision)) => revision,
            Ok(None) => return Ok(ChatAccess::Missing),
            Err(error) => {
                let status = authority::binding_status(cluster, &id, std::slice::from_ref(&scope.reference)).await?;
                return if status.as_slice() == [vault::provider::BindingStatus::Missing] {
                    Ok(ChatAccess::Missing)
                } else {
                    Err(error)
                };
            }
        };
        use futures_util::{stream, StreamExt};
        let checks = stream::iter(revision.placement.recipients.into_keys()).map(|holder| {
            let scope = &scope;
            let local = &local;
            let key = &key;
            async move {
                let status = if &holder == local {
                    self.holder_chat_access(cluster, scope, local, key).await
                } else {
                    self.protected_rpc(&holder, vault::provider::HOLDER_CHAT_ACCESS, scope.clone(), std::time::Duration::from_secs(3)).await
                };
                (holder, status)
            }
        }).buffer_unordered(8);
        futures_util::pin_mut!(checks);
        let mut denied = None;
        while let Some((holder, state)) = checks.next().await {
            match state {
                Ok(ChatAccess::Authorized) => return Ok(ChatAccess::Authorized),
                Ok(ChatAccess::NeedsAccess { owner }) if owner.as_ref() == Some(&holder) => {
                    return Ok(ChatAccess::NeedsAccess { owner });
                }
                Ok(ChatAccess::NeedsAccess { .. }) => denied = Some(ChatAccess::NeedsAccess { owner: None }),
                _ => (),
            }
        }
        Ok(denied.unwrap_or(ChatAccess::Unavailable))
    }

    pub(super) async fn connect_provider(
        &self,
        cluster: &dyn ClusterAccess,
        store: &ReplicaStore,
        local: &Recipient,
        mut target: ProviderAccountTarget,
        credential: ProviderCredential,
        scopes: Vec<(String, String)>,
    ) -> Result<(ItemRef, String)> {
        let (cluster_id, node) = self.local_ids()?;
        let renewal = RenewalProtocol::from_provider(&target.provider);
        if (target.account.is_empty() && !matches!(target.expected, AccountExpectation::New))
            || target.account.trim() != target.account
            || (renewal.is_none() && vault::ApiKeyProvider::from_id(&target.provider).is_none())
            || scopes.is_empty()
        {
            return Err(Error::Invalid);
        }
        let prefix = format!("provider.{}.", target.provider);
        for (op, dest) in &scopes {
            let url = url::Url::parse(dest).map_err(|_| Error::Invalid)?;
            if !vault::provider::supports_operation(&target.provider, op)
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
                || (!op.ends_with(".voice") && url.query().is_some())
                || !(url.scheme() == "https" || (op.ends_with(".voice") && url.scheme() == "wss"))
            {
                return Err(Error::Invalid);
            }
        }
        let member_key = cluster_member_key(&node);
        let rows = cluster
            .kv_get_authoritative_exact_set_async(vec![
                PROVIDERS.into(),
                member_key,
                VAULT_WRITER_FLOOR_KEY.into(),
            ])
            .await
            .map_err(|_| Error::Stale)?
            .value;
        let [source, Some(member), floor] = rows.as_slice() else {
            return Err(Error::Stale);
        };
        let membership: ClusterMemberRecord = member.decode().map_err(|_| Error::Denied)?;
        if member.key != cluster_member_key(&node)
            || membership.cluster_id != cluster_id
            || membership.node_id != node
            || membership.node_public_key != local.member_key
            || !membership.state.is_authorized()
        {
            return Err(Error::Denied);
        }
        if source.as_ref().is_some_and(|e| e.key != PROVIDERS)
            || floor.as_ref().is_some_and(|e| {
                e.key != VAULT_WRITER_FLOOR_KEY
                    || e.decode::<RaftWriterProtocol>().ok() != Some(RaftWriterProtocol::VaultV1)
            })
        {
            return Err(Error::Stale);
        }
        let mut doc = cutover::document(source.as_ref())?;
        if source.is_none() && floor.is_none() {
            // Preserve all existing local-only account settings at first clustered write.
            for path in ["configs/lm/providers.json", "config/models.json"] {
                if let Some(bytes) =
                    sinomo_core::storage::durable_file::read_optional_object_file_bytes(
                        &self.data.root().join(path),
                        16 * 1024 * 1024,
                    )
                    .map_err(|_| Error::Storage)?
                {
                    let bytes = zeroize::Zeroizing::new(bytes);
                    doc = cutover::document_value(
                        serde_json::from_slice(&bytes).map_err(|_| Error::Invalid)?,
                    )?;
                    break;
                }
            }
        }
        let identity = match &credential {
            ProviderCredential::New(value) => login::identity(&target.provider, value),
            ProviderCredential::Saved { .. } => None,
        };
        let matching_item = self
            .resolve_provider_login(cluster, store, &doc, &mut target, identity.as_ref())
            .await?;
        let digest = identity.as_ref().and_then(|i| i.digest.as_deref());
        let grants = vault::provider_use_grants(&node, &local.member_key, scopes);
        let (r, head, mut placement, mut item, prior_token, changed, previous) =
            match (credential, matching_item) {
                (ProviderCredential::New(value), Some((r, head, current, mut item))) => {
                    bind_document(&mut doc, &target, &r, digest)?;
                    item.value = value;
                    (
                        r,
                        head,
                        current.placement.clone(),
                        item,
                        None,
                        true,
                        Some(current),
                    )
                }
                (ProviderCredential::New(value), None) => {
                    if value.expose_secret().trim().is_empty() {
                        return Err(Error::Invalid);
                    }
                    let r = ItemRef::new(store)?;
                    bind_document(&mut doc, &target, &r, digest)?;
                    let head = authority::reserve(cluster, &r).await?;
                    let placement = Placement {
                        cluster: cluster_id.clone(),
                        item: r.item.clone(),
                        owner_key: r.owner_key,
                        revision: 2,
                        recipients: [(node.clone(), local.clone())].into(),
                    };
                    let item = Item {
                        record: None,
                        module_owner: None,
                        renewal,
                        label: format!("{} · {}", target.provider, target.account),
                        value,
                        grants: Default::default(),
                    };
                    (r, head, placement, item, None, true, None)
                }
                (
                    ProviderCredential::Saved {
                        reference: r,
                        revision,
                    },
                    _,
                ) => {
                    let (head, current) =
                        authority::resolve(cluster, &cluster_id, &r, &node, None).await?;
                    if crate::withdrawal::effect_epoch(&head, &current) != revision {
                        return Err(Error::ReviewChanged);
                    }
                    let mut item = store.item(&node, &current)?;
                    if !vault::provider::compatible(
                        &target.provider,
                        &crate::records::library_kind(&item)?,
                    ) || item.grants.iter().any(|g| {
                        g.operation.starts_with("provider.") && !g.operation.starts_with(&prefix)
                    }) {
                        return Err(Error::Denied);
                    }
                    let saved_identity = login::identity(&target.provider, &item.value);
                    bind_document(
                        &mut doc,
                        &target,
                        &r,
                        saved_identity.as_ref().and_then(|i| i.digest.as_deref()),
                    )?;
                    let changed = !grants.is_subset(&item.grants);
                    let prior_token = if changed && renewal.is_some() {
                        let (slot, value) = self
                            .effective_token(cluster, &r, &node, &head, &current, Some(store))
                            .await?;
                        item.value = value;
                        Some(slot)
                    } else {
                        None
                    };
                    (
                        r,
                        head,
                        current.placement.clone(),
                        item,
                        prior_token,
                        changed,
                        Some(current),
                    )
                }
            };
        let mut staged = None;
        let mut tx = if changed {
            use ring::signature::KeyPair;
            let signer = store.signer()?;
            if signer.public_key().as_ref() != r.owner_key {
                return Err(Error::Denied);
            }
            item.grants
                .retain(|old| !grants.iter().any(|g| super::service::same_grant(old, g)));
            item.grants.extend(grants);
            placement.revision = head.version.0.checked_add(1).ok_or(Error::Invalid)?;
            authority::validate_recipients(cluster, &cluster_id, &placement.recipients).await?;
            let (next, sealed) = store.encrypt_owned(&placement, &item, previous.as_ref())?;
            let tx = authority::prepare_publish(
                &cluster_id,
                &r,
                &head,
                &signer,
                Some(next.clone()),
                prior_token.as_ref(),
            )?;
            store.accept(&node, &next, &sealed)?;
            staged = Some(next);
            tx
        } else {
            KvTxn {
                compares: vec![at_revision(&head)],
                success: vec![],
                failure: vec![],
            }
        };
        if !changed && let Some(prev) = &previous {
            crate::withdrawal::fence(
                &mut tx,
                &head,
                prev,
                &prev
                    .withdrawal
                    .as_ref()
                    .map(|p| p.withdrawn.clone())
                    .unwrap_or_default(),
            )?;
        }
        tx.compares.push(at_revision(member));
        if source.is_none() {
            tx.compares
                .push(
                    floor
                        .as_ref()
                        .map(at_revision)
                        .unwrap_or_else(|| KvCompare::Missing {
                            key: VAULT_WRITER_FLOOR_KEY.into(),
                        }),
                );
        }
        tx.compares.push(
            source
                .as_ref()
                .map(at_revision)
                .unwrap_or_else(|| KvCompare::Missing {
                    key: PROVIDERS.into(),
                }),
        );
        tx.success
            .push(KvOp::put_serde(PROVIDERS, &doc, None).map_err(|_| Error::Invalid)?);
        let result = cluster
            .kv_commit_compact_async(KvTxnRequest::generated(tx))
            .await
            .map_err(|_| Error::UnknownOutcome)?;
        match result.txn_response {
            Some(reply) if reply.succeeded => (),
            Some(_) => {
                if let Some(next) = &staged {
                    store.discard_staged(next)?;
                }
                return Err(Error::BindingChanged);
            }
            None => return Err(Error::UnknownOutcome),
        }
        self.wake.notify_one();
        Ok((r, target.account))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn reference() -> ItemRef {
        ItemRef {
            owner_key: [7; 32],
            item: sinomo_core::Id::generate(),
        }
    }
    #[test]
    fn gateway_account_stores_routing_and_reconnecting_preserves_it() {
        let mut doc = json!({"value":{"accounts":[]}});
        let mut target = ProviderAccountTarget::for_config(
            &sinomo_api::lm::ModelConfig::default(),
            "openrouter",
            "work",
        );
        target.openrouter_upstreams = "anthropic, google-vertex/us-east5, anthropic".into();
        let key = reference();
        bind_document(&mut doc, &target, &key, None).unwrap();
        let config: sinomo_api::lm::ModelConfig =
            serde_json::from_value(doc["value"].clone()).unwrap();
        assert_eq!(
            config.accounts[0]
                .options
                .openrouter_only()
                .unwrap()
                .unwrap(),
            ["anthropic", "google-vertex/us-east5"]
        );
        let reconnect = ProviderAccountTarget::for_config(&config, "openrouter", "work");
        bind_document(&mut doc, &reconnect, &reference(), None).unwrap();
        assert_eq!(
            doc["value"]["accounts"][0]["options"],
            serde_json::to_value(&config.accounts[0].options).unwrap()
        );
    }

    #[test]
    fn reconnect_changes_only_the_reviewed_account_binding() {
        let old = reference();
        let fresh = reference();
        let mut document = json!({"key":"lm.providers","updated_at":"before","value":{"default_provider":"openai","default_account":"work","custom":2,"accounts":[
            {"provider":"openai","account":"work","credential_ref":old.encode(),"enabled":false,"default_model":"work-model","options":{"reasoning_effort":"high"},"future_option":5},
            {"provider":"openai","account":"other","credential_ref":old.encode()}
        ]}});
        let mut target = ProviderAccountTarget {
            provider: "openai".into(),
            account: "work".into(),
            model: Some("work-model".into()),
            base: None,
            openrouter_upstreams: String::new(),
            expected: AccountExpectation::Existing {
                reference: Some(old.encode()),
            },
        };
        let before = document.clone();
        bind_document(&mut document, &target, &fresh, None).unwrap();
        let mut expected = before["value"].clone();
        expected["accounts"][0]["credential_ref"] = fresh.encode().into();
        assert_eq!(document["value"], expected);
        assert!(matches!(
            bind_document(&mut document, &target, &reference(), None),
            Err(Error::BindingChanged)
        ));
        target.expected = AccountExpectation::Existing {
            reference: Some(fresh.encode()),
        };
        target.base = Some("https://changed.example".into());
        assert!(matches!(
            bind_document(&mut document, &target, &reference(), None),
            Err(Error::BindingChanged)
        ));
        target.provider = "deepseek".into();
        target.expected = AccountExpectation::New;
        assert!(matches!(
            bind_document(&mut document, &target, &old, None),
            Err(Error::Denied)
        ));
        assert_eq!(document["value"], expected);
    }
}

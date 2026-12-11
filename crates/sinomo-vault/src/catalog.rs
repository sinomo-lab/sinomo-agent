//! Cluster membership permits catalog discovery. Private details additionally
//! require current holder authority and an authenticated, decryptable replica.
use super::{Error, ReplicaStore, Result, authority, service::VaultService};
use ring::signature::KeyPair;
use sinomo_api::vault::{self, ItemSummary, LibraryKind, OperatorReply, Recipient};
use sinomo_core::{node::load_main_node_identity, service::ClusterAccess};
use std::collections::BTreeMap;

impl VaultService {
    pub(super) async fn catalog(
        &self,
        cluster: &dyn ClusterAccess,
        replica: Option<(&ReplicaStore, &Recipient)>,
        include_grants: bool,
    ) -> Result<OperatorReply> {
        let (cluster_id, node) = self.local_ids()?;
        let identity = load_main_node_identity(&self.data.root()).map_err(|_| Error::Crypto)?;
        let nodes =
            authority::grant_nodes(cluster, &cluster_id, &node, &identity.public_key).await?;
        let providers = cluster
            .kv_get_authoritative_async(crate::cutover::PROVIDERS)
            .await
            .map_err(|_| Error::Stale)?
            .value;
        let document = crate::cutover::document(providers.as_ref())?;
        let mut labels = BTreeMap::<&str, Vec<String>>::new();
        for account in document["value"]["accounts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if let Some(reference) = account["credential_ref"].as_str()
                && let Ok((provider, name)) = crate::cutover::account_identity(account)
            {
                labels
                    .entry(reference)
                    .or_default()
                    .push(format!("{provider} · {name}"));
            }
        }
        let mut reply = OperatorReply {
            execution_unlocked: Some(
                replica.is_some()
                    && self
                        .live
                        .lock()
                        .map_err(|_| Error::Storage)?
                        .store
                        .is_unlocked(),
            ),
            node: Some(node.clone()),
            grant_nodes: nodes,
            ..Default::default()
        };
        for (reference, revision) in authority::heads(cluster, &cluster_id).await? {
            let Some(mut revision) = revision else {
                continue;
            };
            if revision.withdrawal.is_some() {
                let (_, current, _) =
                    authority::policy_state(cluster, &cluster_id, &reference).await?;
                let Some(mut current) = current else { continue };
                for withdrawn in crate::withdrawal::removed(&current) {
                    current.placement.recipients.remove(&withdrawn.node);
                }
                revision = current;
            }
            let private = if let Some((store, local)) = replica
                && revision.placement.recipients.get(&node) == Some(local)
            {
                match authority::resolve(cluster, &cluster_id, &reference, &node, None).await {
                    Ok((head, current)) => match store.item(&node, &current) {
                        Ok(item) => Some((store, head, current, item)),
                        Err(Error::MissingRevision) => None,
                        Err(e) => return Err(e),
                    },
                    Err(Error::RekeyPending | Error::Denied) => None,
                    Err(e) => return Err(e),
                }
            } else {
                None
            };
            let mut provider_accounts = labels
                .remove(reference.encode().as_str())
                .unwrap_or_default();
            provider_accounts.sort();
            provider_accounts.dedup();
            let Some((store, head, current, item)) = private else {
                let label = if provider_accounts.is_empty() {
                    format!("Credential {}", reference.item)
                } else {
                    provider_accounts.join(", ")
                };
                reply.items.push(ItemSummary {
                    provider_accounts,
                    reference,
                    label,
                    kind: LibraryKind::Protected,
                    revision: revision.placement.revision,
                    holders: revision.placement.recipients.into_keys().collect(),
                    grants: Vec::new(),
                    owned_here: false,
                    reveal_nodes: Vec::new(),
                    module_workload: None,
                    unavailable_once: Default::default(),
                    publication_pending: false,
                });
                continue;
            };
            let mut unavailable_once = std::collections::BTreeSet::new();
            if include_grants {
                for grant in &item.grants {
                    if let vault::records::GrantLifetime::Once(id) = &grant.lifetime
                        && crate::claims::available(cluster, &reference, &head, &current, id)
                            .await
                            .is_err()
                    {
                        unavailable_once.insert(id.clone());
                    }
                }
            }
            reply.items.push(vault::ItemSummary {
                provider_accounts,
                reveal_nodes: current
                    .placement
                    .recipients
                    .keys()
                    .filter(|n| crate::reveal::permitted(&item, &current, n))
                    .cloned()
                    .collect(),
                publication_pending: false,
                owned_here: store.signer()?.public_key().as_ref() == reference.owner_key,
                kind: crate::records::library_kind(&item)?,
                unavailable_once,
                module_workload: item
                    .module_owner
                    .as_ref()
                    .map(|o| format!("component/module-vault/{}/{}", o.module, o.namespace)),
                reference,
                label: item.label,
                revision: crate::withdrawal::effect_epoch(&head, &current),
                holders: current.placement.recipients.into_keys().collect(),
                grants: item
                    .grants
                    .into_iter()
                    .filter(|g| g.operation != vault::HUMAN_REVEAL)
                    .collect(),
            });
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Item, SecretValue, renewal::tests::Authority, test_nodes::node};
    use sinomo_api::vault::{
        OperatorCommand,
        provider::{AccountExpectation, ProviderAccountTarget, ProviderCredential},
    };
    use sinomo_core::Id;
    use std::sync::Arc;

    #[tokio::test]
    async fn two_nodes_list_the_same_accounts_and_migrated_items_without_sharing_secrets() {
        let db = Arc::new(Authority::default());
        let cluster = Id::generate();
        let a = node(db.clone(), &cluster);
        let b = node(db.clone(), &cluster);
        let legacy = a
            .store
            .manage_local(OperatorCommand::Create {
                item: Item {
                    record: None,
                    module_owner: None,
                    renewal: None,
                    label: "private label".into(),
                    value: SecretValue::new("private record value".into()),
                    grants: Default::default(),
                },
                recipients: Default::default(),
            })
            .unwrap()
            .reference
            .unwrap();
        for _ in 0..2 {
            a.service
                .migrate_local_records(db.as_ref(), &a.store, &a.local)
                .await
                .unwrap();
        }
        let (account, _) = a
            .service
            .connect_provider(
                db.as_ref(),
                &a.store,
                &a.local,
                ProviderAccountTarget {
                    openrouter_upstreams: String::new(),
                    expected: AccountExpectation::New,
                    provider: "openai".into(),
                    account: "work".into(),
                    base: None,
                    model: None,
                },
                ProviderCredential::New(SecretValue::new("provider test secret".into())),
                vec![(
                    "provider.openai.chat".into(),
                    "https://api.example.test/chat".into(),
                )],
            )
            .await
            .unwrap();
        let scope = vault::provider::ChatScope {
            reference: account.clone(), operation: "provider.openai.chat".into(),
            destination: "https://api.example.test/chat".into(),
        };
        use vault::provider::ChatAccess;
        assert_eq!(a.service.chat_access(db.as_ref(), scope.clone()).await.unwrap(), ChatAccess::Authorized);
        let check_peer = |query| a.service.holder_chat_access(db.as_ref(), query, &b.node, &b.local.member_key);
        let denied = ChatAccess::NeedsAccess { owner: Some(a.node.clone()) };
        assert_eq!(check_peer(&scope).await.unwrap(), denied);
        let grant = crate::UseGrant {
            source: sinomo_api::vault::GrantSource::node(
                b.node.clone(),
                b.local.member_key.clone(),
            ),
            workload: format!("component/{}", vault::MODEL_HOST),
            operation: scope.operation.clone(),
            destination: scope.destination.clone(),
            lifetime: Default::default(),
        };
        a.service.update(db.as_ref(), &cluster, &a.node, &a.store, &account, None, Some(grant.clone()), None).await.unwrap();
        assert_eq!(check_peer(&scope).await.unwrap(), ChatAccess::Authorized);
        let redirected = vault::provider::ChatScope { destination: "https://other.example.test/chat".into(), ..scope.clone() };
        assert_eq!(check_peer(&redirected).await.unwrap(), denied);
        assert!(a.service.holder_chat_access(db.as_ref(), &scope, &b.node, &a.local.member_key).await.is_err());
        a.service.update(db.as_ref(), &cluster, &a.node, &a.store, &account, None, None, Some(vault::ItemEdit::Revoke(grant))).await.unwrap();
        assert_eq!(check_peer(&scope).await.unwrap(), denied);
        a.service
            .update(
                db.as_ref(),
                &cluster,
                &a.node,
                &a.store,
                &account,
                None,
                None,
                Some(vault::ItemEdit::Rename("personal account label".into())),
            )
            .await
            .unwrap();
        let (head, revision, _) = authority::policy_state(db.as_ref(), &cluster, &account)
            .await
            .unwrap();
        a.service
            .connect_provider(
                db.as_ref(),
                &a.store,
                &a.local,
                ProviderAccountTarget {
                    openrouter_upstreams: String::new(),
                    expected: AccountExpectation::New,
                    provider: "openai".into(),
                    account: "other".into(),
                    base: None,
                    model: None,
                },
                ProviderCredential::Saved {
                    reference: account.clone(),
                    revision: crate::withdrawal::effect_epoch(&head, &revision.unwrap()),
                },
                vec![(
                    "provider.openai.chat".into(),
                    "https://api.example.test/chat".into(),
                )],
            )
            .await
            .unwrap();
        let owner = a
            .service
            .catalog(db.as_ref(), Some((&a.store, &a.local)), true)
            .await
            .unwrap();
        let other = b
            .service
            .catalog(db.as_ref(), Some((&b.store, &b.local)), true)
            .await
            .unwrap();
        let directory = b.service.catalog(db.as_ref(), None, false).await.unwrap();
        for reply in [&owner, &other, &directory] {
            assert_eq!(reply.items.len(), 2);
            assert!(reply.items.iter().any(|i| i.reference == legacy));
            assert_eq!(
                reply
                    .items
                    .iter()
                    .find(|i| i.reference == account)
                    .unwrap()
                    .provider_accounts,
                ["openai · other", "openai · work"]
            );
        }
        assert!(owner.items.iter().any(|i| i.label == "private label"));
        assert!(
            owner
                .items
                .iter()
                .any(|i| i.label == "personal account label")
        );
        for reply in [&other, &directory] {
            assert!(
                reply
                    .items
                    .iter()
                    .any(|i| i.label == "openai · other, openai · work")
            );
            assert!(
                reply
                    .items
                    .iter()
                    .all(|i| matches!(i.kind, LibraryKind::Protected)
                        && !i.owned_here
                        && i.grants.is_empty())
            );
            let encoded = serde_json::to_string(reply).unwrap();
            for private in [
                "private label",
                "personal account label",
                "private record value",
                "provider test secret",
            ] {
                assert!(!encoded.contains(private));
            }
        }
        assert!(
            authority::resolve(db.as_ref(), &cluster, &account, &b.node, None)
                .await
                .is_err()
        );
        authority::publish(
            db.as_ref(),
            &cluster,
            &legacy,
            &authority::policy_state(db.as_ref(), &cluster, &legacy)
                .await
                .unwrap()
                .0,
            &a.store.signer().unwrap(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            b.service
                .catalog(db.as_ref(), None, false)
                .await
                .unwrap()
                .items
                .len(),
            1
        );
    }

    #[test]
    fn automatic_setup_checks_node_identity_and_keeps_existing_keys() {
        let root = tempfile::tempdir().unwrap();
        let data = sinomo_core::local::SinomoDataDir::new(root.path());
        sinomo_core::node::load_or_create_main_node_identity(&data.root()).unwrap();
        sinomo_core::node::LocalNodePermissionStore::new(data.root())
            .mutate(|permissions| Ok(permissions.set_remote_management_enabled(true)))
            .unwrap();
        let mut store = ReplicaStore::new(&data);
        assert!(!store.requires_passphrase().unwrap());
        assert!(
            store
                .open_managed(&data, &SecretValue::new("wrong node proof".into()))
                .is_err()
        );
        assert!(!store.initialized().unwrap());
        let key = ReplicaStore::node_credential(&data).unwrap();
        store.open_managed(&data, &key).unwrap();
        let public = store.public_key().unwrap();
        let mut reopened = ReplicaStore::new(&data);
        reopened.open_managed(&data, &key).unwrap();
        assert_eq!(public, reopened.public_key().unwrap());
        assert!(!reopened.requires_passphrase().unwrap());

        let legacy = tempfile::tempdir().unwrap();
        let data = sinomo_core::local::SinomoDataDir::new(legacy.path());
        sinomo_core::node::load_or_create_main_node_identity(&data.root()).unwrap();
        let mut prior = ReplicaStore::new(&data);
        let old_key = prior.initialize(b"original passphrase").unwrap();
        assert!(prior.requires_passphrase().unwrap());
        assert!(
            prior
                .open_managed(&data, &ReplicaStore::node_credential(&data).unwrap())
                .is_err()
        );
        assert_eq!(old_key, prior.unlock(b"original passphrase").unwrap());
    }
}

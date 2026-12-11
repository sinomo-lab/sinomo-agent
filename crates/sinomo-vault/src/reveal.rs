//! Human reveal is an owner-approved operation on a specific replica enrollment.
use crate::{
    Error, Item, ItemRef, ReplicaStore, Result, Revision, UseGrant, authority,
    service::VaultService,
};
use ring::signature::KeyPair;
use sinomo_api::vault::{self, records::GrantLifetime};
use sinomo_core::{Id, service::ClusterAccess};

pub(super) fn grant(revision: &Revision, node: &Id) -> Result<UseGrant> {
    let holder = revision
        .placement
        .recipients
        .get(node)
        .ok_or(Error::InvalidRecipient)?;
    let permit = match &revision.withdrawal {
        Some(policy) => policy
            .replicas
            .get(node)
            .filter(|id| !policy.withdrawn.contains_key(*id))
            .cloned()
            .ok_or(Error::Denied)?,
        None => crate::withdrawal::legacy_replica_permit(revision, node),
    };
    Ok(UseGrant {
        source: sinomo_api::vault::GrantSource::node(node.clone(), holder.member_key.clone()),
        workload: vault::HUMAN_OPERATOR.into(),
        operation: vault::HUMAN_REVEAL.into(),
        destination: permit.to_string(),
        lifetime: GrantLifetime::Ongoing,
    })
}

pub(super) fn permitted(item: &Item, revision: &Revision, node: &Id) -> bool {
    item.module_owner.is_none()
        && item.renewal.is_none()
        && grant(revision, node).is_ok_and(|g| item.grants.contains(&g))
}

impl VaultService {
    pub(crate) async fn operator_value(
        &self,
        cluster: &dyn ClusterAccess,
        store: &ReplicaStore,
        reference: &ItemRef,
        field: Option<&str>,
    ) -> Result<vault::SecretValue> {
        let (cluster_id, local) = self.local_ids()?;
        let (head, revision) =
            authority::resolve(cluster, &cluster_id, reference, &local, None).await?;
        store.check_enrollment(
            &cluster_id,
            &local,
            &revision.placement.recipients[&local].member_key,
        )?;
        let item = store.item(&local, &revision)?;
        if store.signer()?.public_key().as_ref() != reference.owner_key
            && !permitted(&item, &revision, &local)
        {
            return Err(Error::Denied);
        }
        let value = crate::records::reveal_value(item, field)?;
        // A withdrawal changes effective authority even when the content head is identical.
        let checked = authority::resolve(cluster, &cluster_id, reference, &local, None).await?;
        if checked != (head, revision) {
            return Err(Error::ReviewChanged);
        }
        Ok(value)
    }

    pub(super) async fn set_reveal(
        &self,
        cluster: &dyn ClusterAccess,
        store: &ReplicaStore,
        r: &ItemRef,
        target: &Id,
        expected: u64,
        allow: bool,
    ) -> Result<()> {
        let (cid, owner) = self.local_ids()?;
        let (head, revision) = authority::resolve(cluster, &cid, r, &owner, None).await?;
        if crate::withdrawal::effect_epoch(&head, &revision) != expected {
            return Err(Error::ReviewChanged);
        }
        if store.signer()?.public_key().as_ref() != r.owner_key || target == &owner {
            return Err(Error::Denied);
        }
        let current = store.item(&owner, &revision)?;
        if current.module_owner.is_some() || current.renewal.is_some() {
            return Err(Error::Denied);
        }
        let permission = grant(&revision, target)?;
        if current.grants.contains(&permission) == allow {
            return Ok(());
        }
        let (add, remove) = if allow {
            (Some(permission), None)
        } else {
            (None, Some(vault::ItemEdit::Revoke(permission)))
        };
        self.update(cluster, &cid, &owner, store, r, Some(expected), add, remove)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{renewal::tests::Authority, test_nodes::node};
    use vault::{OperatorCommand, SecretValue, records::RecordKind};
    #[tokio::test]
    async fn local_reauthentication_needs_a_current_human_permission_and_returns_one_field() {
        let db = std::sync::Arc::new(Authority::default());
        let cid = Id::generate();
        let owner = node(db.clone(), &cid);
        let holder = node(db.clone(), &cid);
        let r = owner
            .store
            .manage_local(OperatorCommand::Create {
                item: Item {
                    label: "Personal".into(),
                    value: SecretValue::new(
                        r#"{"number":"first-sensitive","address":"second-sensitive"}"#.into(),
                    ),
                    record: Some(RecordKind::Fields),
                    module_owner: None,
                    renewal: None,
                    grants: Default::default(),
                },
                recipients: Default::default(),
            })
            .unwrap()
            .reference
            .unwrap();
        let mut review = owner
            .service
            .publication_review(db.as_ref(), &owner.store, &r, &[], &owner.local)
            .await
            .unwrap();
        review
            .holders
            .insert(holder.node.clone(), holder.local.clone());
        owner
            .service
            .publish_local(db.as_ref(), &owner.store, review, &owner.local)
            .await
            .unwrap();
        let (head, rev) = authority::resolve(db.as_ref(), &cid, &r, &owner.node, None)
            .await
            .unwrap();
        holder
            .store
            .accept(&holder.node, &rev, &owner.store.envelope(&rev).unwrap())
            .unwrap();
        assert!(matches!(
            holder
                .service
                .operator_value(db.as_ref(), &holder.store, &r, Some("number"))
                .await,
            Err(Error::Denied)
        ));
        // The first edit of a legacy item assigns the reviewed holder a stable permit.
        let mut source = owner.store.item(&owner.node, &rev).unwrap();
        let (legacy, _) = crate::PlacementExt::encrypt(&rev.placement, &source).unwrap();
        source.grants.insert(grant(&legacy, &holder.node).unwrap());
        let (upgraded, _) = owner
            .store
            .encrypt_owned(&rev.placement, &source, Some(&legacy))
            .unwrap();
        assert!(permitted(&source, &upgraded, &holder.node));
        let mut removed = rev.placement.clone();
        removed.recipients.remove(&holder.node);
        let (without_holder, _) = owner
            .store
            .encrypt_owned(&removed, &source, Some(&upgraded))
            .unwrap();
        let (readmitted, _) = owner
            .store
            .encrypt_owned(&rev.placement, &source, Some(&without_holder))
            .unwrap();
        assert!(!permitted(&source, &readmitted, &holder.node));
        let before = crate::withdrawal::effect_epoch(&head, &rev);
        owner
            .service
            .set_reveal(db.as_ref(), &owner.store, &r, &holder.node, before, true)
            .await
            .unwrap();
        let (head, rev) = authority::resolve(db.as_ref(), &cid, &r, &owner.node, None)
            .await
            .unwrap();
        holder
            .store
            .accept(&holder.node, &rev, &owner.store.envelope(&rev).unwrap())
            .unwrap();
        assert!(matches!(
            holder
                .service
                .operator_value(db.as_ref(), &holder.store, &r, None)
                .await,
            Err(Error::ChooseField)
        ));
        assert_eq!(
            holder
                .service
                .operator_value(db.as_ref(), &holder.store, &r, Some("number"))
                .await
                .unwrap()
                .expose_secret(),
            "first-sensitive"
        );
        assert!(matches!(
            owner
                .service
                .set_reveal(db.as_ref(), &owner.store, &r, &holder.node, before, false)
                .await,
            Err(Error::ReviewChanged)
        ));
        owner
            .service
            .set_reveal(
                db.as_ref(),
                &owner.store,
                &r,
                &holder.node,
                crate::withdrawal::effect_epoch(&head, &rev),
                false,
            )
            .await
            .unwrap();
        assert!(
            holder
                .service
                .operator_value(db.as_ref(), &holder.store, &r, Some("number"))
                .await
                .is_err()
        );
    }
}

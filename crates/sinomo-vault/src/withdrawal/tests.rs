use super::*;
use super::{cleanup::confirmed, directory::seed};
use crate::{test_nodes::node, renewal::tests::Authority};
use std::sync::Arc;
use vault::records::{GrantLifetime, RecordKind};

#[tokio::test]
async fn independent_permits_fence_stale_publications_and_old_snapshots() {
    let db = Arc::new(Authority::default());
    let cluster = Id::generate();
    let a = node(db.clone(), &cluster);
    let b = node(db.clone(), &cluster);
    let manager = node(db.clone(), &cluster);
    let r = ItemRef::new(&a.store).unwrap();
    let grant = |op: &str| UseGrant {
        source: sinomo_api::vault::GrantSource::node(b.node.clone(), b.local.member_key.clone()),
        workload: "component/billing".into(),
        lifetime: GrantLifetime::Ongoing,
        operation: "record.field.submit".into(),
        destination: format!("https://fixture.invalid/submit#field={op}"),
    };
    let item = Item {
        label: "private billing".into(),
        value: vault::SecretValue::new(r#"{"one":"private-one","two":"private-two"}"#.into()),
        record: Some(RecordKind::Fields),
        renewal: None,
        module_owner: None,
        grants: [grant("one"), grant("two")].into(),
    };
    let placement = Placement {
        cluster: cluster.clone(),
        item: r.item.clone(),
        owner_key: r.owner_key,
        revision: 2,
        recipients: [
            (a.node.clone(), a.local.clone()),
            (b.node.clone(), b.local.clone()),
        ]
        .into(),
    };
    let (mut base, envelope) = a.store.encrypt_owned(&placement, &item, None).unwrap();
    let key = seed(&a.store, &base, &manager.node, &manager.local)
        .unwrap()
        .signer()
        .unwrap();
    base.withdrawal.as_mut().unwrap().manager = Some(Manager {
        node: manager.node.clone(),
        recipient: manager.local.clone(),
        signing_key: public(&key).unwrap(),
    });
    let reserved = authority::reserve(db.as_ref(), &r).await.unwrap();
    a.store.accept(&a.node, &base, &envelope).unwrap();
    b.store.accept(&b.node, &base, &envelope).unwrap();
    authority::publish(
        db.as_ref(),
        &cluster,
        &r,
        &reserved,
        &a.store.signer().unwrap(),
        Some(base.clone()),
    )
    .await
    .unwrap();
    let (head, approved) = authority::resolve(db.as_ref(), &cluster, &r, &b.node, None)
        .await
        .unwrap();
    let policy = approved.withdrawal.as_ref().unwrap();
    let denied = policy.grants[0].id.clone();
    let lost = policy.replicas[&a.node].clone();
    let stale =
        authority::prepare_publish(&cluster, &r, &head, &a.store.signer().unwrap(), None, None)
            .unwrap();
    assert!(
        withdraw(
            db.as_ref(),
            &approved,
            &head,
            &denied,
            &b.node,
            &b.local.member_key,
            &b.store.signer().unwrap()
        )
        .await
        .is_err()
    );
    withdraw(
        db.as_ref(),
        &approved,
        &head,
        &denied,
        &manager.node,
        &manager.local.member_key,
        &key,
    )
    .await
    .unwrap();
    assert!(
        !db.kv_commit_compact_async(KvTxnRequest::generated(stale))
            .await
            .unwrap()
            .txn_response
            .unwrap()
            .succeeded
    );
    let (_, approved) = authority::resolve(db.as_ref(), &cluster, &r, &b.node, None)
        .await
        .unwrap();
    assert_eq!(b.store.item(&b.node, &approved).unwrap().grants.len(), 1);
    withdraw(
        db.as_ref(),
        &approved,
        &head,
        &lost,
        &manager.node,
        &manager.local.member_key,
        &key,
    )
    .await
    .unwrap();
    assert!(matches!(
        authority::resolve(db.as_ref(), &cluster, &r, &b.node, None).await,
        Err(Error::RekeyPending)
    ));
    let (entry, raw, removals) = authority::policy_state(db.as_ref(), &cluster, &r)
        .await
        .unwrap();
    let raw = raw.unwrap();
    b.service
        .rekey(db.as_ref(), &entry, &raw, &b.node)
        .await
        .unwrap();
    let (_, ready) = authority::resolve(db.as_ref(), &cluster, &r, &b.node, None)
        .await
        .unwrap();
    assert_ne!(ready.ciphertext_digest, base.ciphertext_digest);
    assert_eq!(ready.placement.recipients.len(), 1);
    assert_eq!(b.store.item(&b.node, &ready).unwrap().grants.len(), 1);
    assert!(
        authority::resolve(db.as_ref(), &cluster, &r, &a.node, None)
            .await
            .is_err()
    );
    let removal = &removals[0];
    assert!(!confirmed(db.as_ref(), &cluster, &r, removal).await.unwrap());
    let replacement = node(db.clone(), &cluster);
    replacement
        .service
        .purge_removal(db.as_ref(), &cluster, &r, removal)
        .await
        .unwrap();
    assert!(!confirmed(db.as_ref(), &cluster, &r, removal).await.unwrap());
    a.service
        .purge_removal(db.as_ref(), &cluster, &r, removal)
        .await
        .unwrap();
    assert!(confirmed(db.as_ref(), &cluster, &r, removal).await.unwrap());
    assert!(a.store.accept(&a.node, &base, &envelope).is_err());
    assert!(matches!(
        a.store.envelope(&base),
        Err(Error::MissingRevision)
    ));
}

#[tokio::test]
async fn rotation_keeps_original_permit_anchors_and_stale_reviews_cannot_regrant() {
    let db = Arc::new(Authority::default());
    let cluster = Id::generate();
    let a = node(db.clone(), &cluster);
    let r = ItemRef::new(&a.store).unwrap();
    let grant = UseGrant {
        source: sinomo_api::vault::GrantSource::node(a.node.clone(), a.local.member_key.clone()),
        workload: "component/fixture".into(),
        lifetime: GrantLifetime::Ongoing,
        operation: "provider.deepseek.chat".into(),
        destination: "https://fixture.invalid/model".into(),
    };
    let mut item = Item {
        label: "private key".into(),
        value: vault::SecretValue::new("test-only".into()),
        record: None,
        renewal: None,
        module_owner: None,
        grants: [grant.clone()].into(),
    };
    let mut placement = Placement {
        cluster: cluster.clone(),
        item: r.item.clone(),
        owner_key: r.owner_key,
        revision: 2,
        recipients: [(a.node.clone(), a.local.clone())].into(),
    };
    let (first, bytes) = a.store.encrypt_owned(&placement, &item, None).unwrap();
    let permit = first.withdrawal.as_ref().unwrap().grants[0].id.clone();
    let signer = a.store.signer().unwrap();
    let reserved = authority::reserve(db.as_ref(), &r).await.unwrap();
    a.store.accept(&a.node, &first, &bytes).unwrap();
    authority::publish(db.as_ref(), &cluster, &r, &reserved, &signer, Some(first))
        .await
        .unwrap();
    let (head, old) = authority::resolve(db.as_ref(), &cluster, &r, &a.node, None)
        .await
        .unwrap();
    placement.revision += 1;
    item.value = vault::SecretValue::new("rotated".into());
    let (next, bytes) = a
        .store
        .encrypt_owned(&placement, &item, Some(&old))
        .unwrap();
    a.store.accept(&a.node, &next, &bytes).unwrap();
    // A retained signed candidate must still point to the original permit.
    let mut candidate =
        authority::prepare_publish(&cluster, &r, &head, &signer, Some(next), None).unwrap();
    withdraw(
        db.as_ref(),
        &old,
        &head,
        &permit,
        &a.node,
        &a.local.member_key,
        &signer,
    )
    .await
    .unwrap();
    let (_, revoked) = authority::resolve(db.as_ref(), &cluster, &r, &a.node, None)
        .await
        .unwrap();
    assert_ne!(effect_epoch(&head, &old), effect_epoch(&head, &revoked));
    candidate.compares.clear();
    assert!(
        db.kv_commit_compact_async(KvTxnRequest::generated(candidate))
            .await
            .unwrap()
            .txn_response
            .unwrap()
            .succeeded
    );
    let (current, still_denied) = authority::resolve(db.as_ref(), &cluster, &r, &a.node, None)
        .await
        .unwrap();
    assert!(
        a.store
            .item(&a.node, &still_denied)
            .unwrap()
            .grants
            .is_empty()
    );
    let anchor = still_denied.withdrawal.as_ref().unwrap().anchors[&permit];
    assert!(anchor < current.modify_revision.0);
    let k = control_key(&r, &permit);
    db.0.lock().unwrap().put_serde(&k, &true, None).unwrap();
    assert!(
        authority::resolve(db.as_ref(), &cluster, &r, &a.node, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn surviving_holder_rekeys_the_effective_oauth_token() {
    let db = Arc::new(Authority::default());
    let cluster = Id::generate();
    let a = node(db.clone(), &cluster);
    let mut b = node(db.clone(), &cluster);
    let r = ItemRef::new(&a.store).unwrap();
    let item = Item {
        label: "OAuth fixture".into(),
        value: vault::SecretValue::new("first-token".into()),
        record: None,
        renewal: Some(vault::RenewalProtocol::Claude),
        module_owner: None,
        grants: Default::default(),
    };
    let placement = Placement {
        cluster: cluster.clone(),
        item: r.item.clone(),
        owner_key: r.owner_key,
        revision: 2,
        recipients: [
            (a.node.clone(), a.local.clone()),
            (b.node.clone(), b.local.clone()),
        ]
        .into(),
    };
    let (base, bytes) = a.store.encrypt_owned(&placement, &item, None).unwrap();
    let id = base.withdrawal.as_ref().unwrap().replicas[&a.node].clone();
    a.store.accept(&a.node, &base, &bytes).unwrap();
    b.store.accept(&b.node, &base, &bytes).unwrap();
    let reserved = authority::reserve(db.as_ref(), &r).await.unwrap();
    let signer = a.store.signer().unwrap();
    authority::publish(db.as_ref(), &cluster, &r, &reserved, &signer, Some(base))
        .await
        .unwrap();
    let (head, current) = authority::resolve(db.as_ref(), &cluster, &r, &b.node, None)
        .await
        .unwrap();
    let (slot, first) = b
        .service
        .effective_token(db.as_ref(), &r, &b.node, &head, &current, None)
        .await
        .unwrap();
    b.service.refresher =
        Arc::new(|_, _| Box::pin(async { Ok(vault::SecretValue::new("rotated-token".into())) }));
    b.service
        .renew(
            db.as_ref(),
            &r,
            &head,
            &current,
            &slot,
            &first,
            &b.node,
            &b.local.member_key,
            &b.node,
        )
        .await
        .unwrap();
    withdraw(
        db.as_ref(),
        &current,
        &head,
        &id,
        &a.node,
        &a.local.member_key,
        &signer,
    )
    .await
    .unwrap();
    let (_, raw, _) = authority::policy_state(db.as_ref(), &cluster, &r)
        .await
        .unwrap();
    b.service
        .rekey(db.as_ref(), &head, &raw.unwrap(), &b.node)
        .await
        .unwrap();
    let (_, effective) = authority::resolve(db.as_ref(), &cluster, &r, &b.node, None)
        .await
        .unwrap();
    let (_, token) = b
        .service
        .effective_token(db.as_ref(), &r, &b.node, &head, &effective, None)
        .await
        .unwrap();
    assert_eq!(token.expose_secret(), "rotated-token");
}

#[tokio::test]
async fn saved_provider_review_observes_withdrawals_and_reapproval_issues_a_fresh_permit() {
    use vault::provider::{AccountExpectation, ProviderAccountTarget, ProviderCredential};
    let db = Arc::new(Authority::default());
    let cluster = Id::generate();
    let owner = node(db.clone(), &cluster);
    sinomo_core::node::LocalNodePermissionStore::new(owner.service.data.root())
        .mutate(|permissions| Ok(permissions.set_remote_management_enabled(true)))
        .unwrap();
    let account = |name: &str| ProviderAccountTarget {
        provider: "deepseek".into(),
        account: name.into(),
        model: None,
        base: None,
        openrouter_upstreams: String::new(),
        expected: AccountExpectation::New,
    };
    let scopes = vec![(
        "provider.deepseek.chat".into(),
        "https://fixture.invalid/chat".into(),
    )];
    let (r, _) = owner
        .service
        .connect_provider(
            db.as_ref(),
            &owner.store,
            &owner.local,
            account("work"),
            ProviderCredential::New(vault::SecretValue::new("synthetic-provider".into())),
            scopes.clone(),
        )
        .await
        .unwrap();
    let (head, before) = authority::resolve(db.as_ref(), &cluster, &r, &owner.node, None)
        .await
        .unwrap();
    let id = before.withdrawal.as_ref().unwrap().grants[0].id.clone();
    let signer = owner.store.signer().unwrap();
    withdraw(
        db.as_ref(),
        &before,
        &head,
        &id,
        &owner.node,
        &owner.local.member_key,
        &signer,
    )
    .await
    .unwrap();
    let connect = |revision| {
        owner.service.connect_provider(
            db.as_ref(),
            &owner.store,
            &owner.local,
            account("second"),
            ProviderCredential::Saved {
                reference: r.clone(),
                revision,
            },
            scopes.clone(),
        )
    };
    assert!(matches!(
        connect(effect_epoch(&head, &before)).await,
        Err(Error::ReviewChanged)
    ));
    let (head, revoked) = authority::resolve(db.as_ref(), &cluster, &r, &owner.node, None)
        .await
        .unwrap();
    assert_eq!(connect(effect_epoch(&head, &revoked)).await.unwrap().0, r);
    let (head, restored) = authority::resolve(db.as_ref(), &cluster, &r, &owner.node, None)
        .await
        .unwrap();
    assert_eq!(
        owner
            .store
            .item(&owner.node, &restored)
            .unwrap()
            .grants
            .len(),
        2
    );
    assert!(matches!(
        withdraw(
            db.as_ref(),
            &restored,
            &head,
            &id,
            &owner.node,
            &owner.local.member_key,
            &signer
        )
        .await,
        Err(Error::ReviewChanged)
    ));
}

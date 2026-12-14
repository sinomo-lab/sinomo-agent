use super::*;
use crate::{test_nodes::node, renewal::tests::Authority, authority::ItemRefExt, Placement, Item};
use std::sync::{Arc, Mutex};
use vault::records::{RecordBinding, RecordOperation, RecordKind};

#[derive(Default)]
struct Recipient {
    posts: Mutex<Vec<Id>>,
    lookups: Mutex<Vec<Id>>,
}
impl vault::CredentialEffects for Recipient {
    fn execute<'a>(
        &'a self,
        _: &'a vault::EffectIdentity,
        action: &'a vault::VaultAction,
        _: &'a vault::SecretValue,
    ) -> vault::CredentialEffectFuture<'a> {
        Box::pin(async move {
            if let vault::VaultAction::Record { invocation, .. } = action {
                self.posts.lock().unwrap().push(invocation.clone());
            }
            Err(vault::CredentialEffectError::Uncertain)
        })
    }
    fn record_status<'a>(
        &'a self,
        _: &'a str,
        receipt: &'a Id,
        guard: &'a vault::CredentialGuard<'a>,
    ) -> vault::ReceiptStatusFuture<'a> {
        Box::pin(async move {
            if guard().await.is_err() {
                return RecordOutcome::Unknown;
            }
            self.lookups.lock().unwrap().push(receipt.clone());
            RecordOutcome::Completed
        })
    }
    fn invalidate(&self, _: Option<&ItemRef>, _: Option<u64>) {}
}
#[tokio::test]
async fn lost_record_reply_keeps_one_receipt_across_replicas_restart_and_reconciliation() {
    let db = Arc::new(Authority::default());
    let cluster = Id::generate();
    let mut a = node(db.clone(), &cluster);
    let mut b = node(db.clone(), &cluster);
    let recipient = Arc::new(Recipient::default());
    a.service.executor = recipient.clone();
    b.service.executor = recipient.clone();
    let r = ItemRef::new(&a.store).unwrap();
    let once = Id::generate();
    let op = Id::generate();
    let grant = |n: &crate::test_nodes::Node, lifetime: GrantLifetime| UseGrant {
        source: sinomo_api::vault::GrantSource::node(n.node.clone(), n.local.member_key.clone()),
        workload: format!("component/{}", vault::FOREGROUND_HOST),
        operation: RecordOperation::Submit.name().into(),
        destination: "https://billing.example.test/post#field=account".into(),
        lifetime,
    };
    let first = grant(&a, GrantLifetime::Once(once.clone()));
    let second = grant(&b, GrantLifetime::Ongoing);
    let item = Item {
        label: "private label".into(),
        value: vault::SecretValue::new(r#"{"account":"private-test-field"}"#.into()),
        record: Some(RecordKind::Fields),
        renewal: None,
        module_owner: None,
        grants: [first.clone(), second.clone()].into(),
    };
    let p = Placement {
        cluster: cluster.clone(),
        owner_key: r.owner_key,
        item: r.item.clone(),
        revision: 2,
        recipients: [
            (a.node.clone(), a.local.clone()),
            (b.node.clone(), b.local.clone()),
        ]
        .into(),
    };
    let (base, bytes) = a.store.encrypt_owned(&p, &item, None).unwrap();
    a.store.accept(&a.node, &base, &bytes).unwrap();
    b.store.accept(&b.node, &base, &bytes).unwrap();
    let pending = authority::reserve(db.as_ref(), &r).await.unwrap();
    authority::publish(
        db.as_ref(),
        &cluster,
        &r,
        &pending,
        &a.store.signer().unwrap(),
        Some(base),
    )
    .await
    .unwrap();
    let request = |id: &Id| vault::UseRequest {
        reference: r.clone(),
        agent: None,
        participant: None,
        action: vault::VaultAction::Record {
            binding: RecordBinding {
                reference: r.clone(),
                operation: RecordOperation::Submit,
                destination: first.destination.clone(),
            },
            invoice: None,
            invocation: id.clone(),
        },
    };
    assert!(
        matches!(a.service.use_local(db.as_ref(),vault::FOREGROUND_HOST,request(&op)).await,Err(Error::RecordUnknown(id)) if id==op)
    );
    let claim = format!(
        "/vault/claims/{}/{}/{}",
        blake3::Hash::from_bytes(r.owner_key).to_hex(),
        r.item,
        once
    );
    assert_eq!(
        db.0.lock()
            .unwrap()
            .get(&claim)
            .unwrap()
            .decode::<Id>()
            .unwrap(),
        op
    );
    assert!(matches!(
        b.service
            .use_local(db.as_ref(), vault::FOREGROUND_HOST, request(&op))
            .await,
        Err(Error::RecordUnknown(_))
    ));
    let mut reopened = ReplicaStore::new(&a.service.data);
    reopened.unlock(b"synthetic local passphrase").unwrap();
    let audit = reopened.recent(&r).unwrap();
    assert!(
        audit
            .iter()
            .any(|e| e.recipient_receipt && e.invocation == op && e.outcome == "unknown")
    );
    let receipt = a
        .service
        .reconcile_record(db.as_ref(), &reopened, &r, &op)
        .await
        .unwrap();
    assert_eq!(
        receipt,
        RecordReceipt {
            receipt: op.clone(),
            outcome: RecordOutcome::Completed,
            evidence: Some(ReceiptEvidence::Recipient)
        }
    );
    assert_eq!(
        a.service
            .reconcile_record(db.as_ref(), &reopened, &r, &op)
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(recipient.posts.lock().unwrap().as_slice(), [op.clone()]);
    assert_eq!(recipient.lookups.lock().unwrap().as_slice(), [op.clone()]);
    assert!(
        reopened
            .recent(&r)
            .unwrap()
            .iter()
            .any(|e| e.invocation == op && e.outcome == "completed")
    );
    assert!(matches!(
        a.service
            .use_local(
                db.as_ref(),
                vault::FOREGROUND_HOST,
                request(&Id::generate())
            )
            .await,
        Err(Error::Denied)
    ));

    let race = Id::generate();
    let (x, y) = tokio::join!(
        b.service
            .use_local(db.as_ref(), vault::FOREGROUND_HOST, request(&race)),
        b.service
            .use_local(db.as_ref(), vault::FOREGROUND_HOST, request(&race))
    );
    assert!(matches!(x, Err(Error::RecordUnknown(_))) && matches!(y, Err(Error::RecordUnknown(_))));
    assert_eq!(
        recipient.posts.lock().unwrap().as_slice(),
        [op, race.clone()]
    );
    let home = admission(db.as_ref(), &race).await.unwrap().unwrap();
    let (head, rev) = authority::resolve(db.as_ref(), &cluster, &r, &b.node, None)
        .await
        .unwrap();
    let tag =
        crate::withdrawal::grant_tag(&a.store.signer().unwrap(), &rev.placement, &second).unwrap();
    let permit = &rev
        .withdrawal
        .as_ref()
        .unwrap()
        .grants
        .iter()
        .find(|p| p.tag == tag)
        .unwrap()
        .id;
    crate::withdrawal::withdraw(
        db.as_ref(),
        &rev,
        &head,
        permit,
        &a.node,
        &a.local.member_key,
        &a.store.signer().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        b.service
            .receipt_on_holder(db.as_ref(), None, &r, &race, &home)
            .await
            .unwrap(),
        RecordReceipt::unknown(&race)
    );
    assert_eq!(recipient.lookups.lock().unwrap().len(), 1);
}

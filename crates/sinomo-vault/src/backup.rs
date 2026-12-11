//! An owner signs both the backup and a tombstone for each exact source version.
//! A recovery transaction retires those originals while publishing grantless
//! replacements. This keeps a rotating token under a single authority.
use crate::{
    Error, Item, ItemRef, Placement, Recipient, ReplicaStore, Result, SecretValue,
    authority::{self, ItemRefExt},
    service::VaultService,
};
use age::x25519;
use crate::store::modules::{Permit, RestoreTarget};
use sinomo_api::vault::{RestorePreview, RestorePreviewItem};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ring::signature::KeyPair;
use crate::recovery_archive::{self, LIMIT};
use serde::{Deserialize, Serialize};
use sinomo_core::{
    Id,
    kv::{KvCompare, KvEntry, KvOp, KvTxn, KvTxnRequest},
    node::cluster_member_key,
    service::ClusterAccess,
};
use zeroize::Zeroizing;
use std::collections::BTreeSet;

const DOMAIN: &str = "sinomo.vault.recovery.v1";
#[derive(Serialize, Deserialize)]
struct RestoreReceipt {
    node: Id,
    target: ItemRef,
}

#[derive(Serialize, Deserialize)]
struct Backup {
    format: u8,
    cluster: Id,
    id: Id,
    owner: [u8; 32],
    records: Vec<Record>,
}
#[derive(Serialize, Deserialize)]
struct Record {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    withdrawn: Option<std::collections::BTreeMap<Id, u64>>,
    source: ItemRef,
    head: u64,
    token: Option<u64>,
    tombstone: String,
    item: Item,
}
fn stamp(e: &KvEntry) -> KvCompare {
    KvCompare::ModifyRevisionEquals {
        key: e.key.clone(),
        revision: e.modify_revision,
    }
}
struct PendingItem {
    target: RestoreTarget,
    reservation: Option<KvEntry>,
    item: Item,
}

pub(crate) struct RestorePlan {
    pub preview: RestorePreview,
    cluster: Id,
    local: Recipient,
    tx: KvTxn,
    pending: Vec<PendingItem>,
    module_permits: std::collections::BTreeMap<String, Permit>,
}

fn active_module_permit(
    store: &ReplicaStore,
    data: &sinomo_core::local::SinomoDataDir,
    module: &str,
) -> Result<Permit> {
    let permit = store.module_permit(module)?;
    let id = sinomo_module::parse_native_dylib_module_id(module).map_err(|_| Error::Denied)?;
    let image = sinomo_module::read_native_dylib_module_loader_state(&data.root(), &id)
        .map_err(|_| Error::Stale)?
        .ok_or(Error::Denied)?;
    if image.content_hash != permit.artifact {
        return Err(Error::Denied);
    }
    Ok(permit)
}

/// Establish that the projected mappings and their eligibility coexisted at a
/// single quorum read. The commit retains the same conditions as transaction fences.
async fn verify_projection(
    db: &dyn ClusterAccess,
    checks: &[KvCompare],
    destinations: &[KvCompare],
) -> Result<()> {
    let mut expected = std::collections::BTreeMap::new();
    for check in checks.iter().chain(destinations) {
        let revision = match check {
            KvCompare::ModifyRevisionEquals { revision, .. } => Some(*revision),
            KvCompare::Missing { .. } => None,
            _ => return Err(Error::Invalid),
        };
        if expected
            .insert(check.key().to_owned(), revision)
            .is_some_and(|old| old != revision)
        {
            return Err(Error::SourceChanged);
        }
    }
    let rows = db
        .kv_get_authoritative_exact_set_async(expected.keys().cloned().collect())
        .await
        .map_err(|_| Error::Stale)?
        .value;
    if rows.len() != expected.len()
        || rows
            .iter()
            .zip(expected)
            .any(|(row, (key, revision))| match row {
                Some(row) => row.key != key || Some(row.modify_revision) != revision,
                None => revision.is_some(),
            })
    {
        return Err(Error::SourceChanged);
    }
    Ok(())
}

impl VaultService {
    pub(crate) async fn export_archive(
        &self,
        db: &dyn ClusterAccess,
        store: &ReplicaStore,
        mut refs: Vec<ItemRef>,
        recipient: &str,
    ) -> Result<String> {
        let recipient: x25519::Recipient =
            recipient.parse().map_err(|_| Error::InvalidRecipient)?;
        let (cluster, node) = self.local_ids()?;
        let signer = store.signer()?;
        let owner = signer
            .public_key()
            .as_ref()
            .try_into()
            .map_err(|_| Error::Crypto)?;
        if refs.is_empty() {
            refs = authority::heads(db, &cluster)
                .await?
                .into_iter()
                .filter_map(|(r, head)| (r.owner_key == owner && head.is_some()).then_some(r))
                .collect();
        }
        let mut seen = BTreeSet::new();
        let mut records = Vec::new();
        let mut observed = Vec::new();
        let mut size = 0usize;
        for r in refs {
            if r.owner_key != owner || !seen.insert(r.key()) {
                return Err(Error::Denied);
            }
            let (head, rev) = authority::resolve(db, &cluster, &r, &node, None).await?;
            observed.push((head.key.clone(), head.modify_revision));
            let mut item = store.item(&node, &rev)?;
            let token = if rev.renewal.is_some() {
                let (slot, value) = self
                    .effective_token(db, &r, &node, &head, &rev, Some(store))
                    .await?;
                observed.push((slot.key, slot.modify_revision));
                item.value = value;
                Some(slot.modify_revision.0)
            } else {
                None
            };
            item.grants.clear();
            if let Some(owner) = item.module_owner.as_mut()
                && let Some(recipient) = &owner.isolated_recipient
                && !owner.recovery_sealed
            {
                let key: x25519::Recipient =
                    recipient.parse().map_err(|_| Error::InvalidRecipient)?;
                let bytes = Zeroizing::new(
                    STANDARD
                        .decode(item.value.expose_secret())
                        .map_err(|_| Error::Crypto)?,
                );
                item.value = SecretValue::new(
                    STANDARD.encode(age::encrypt(&key, &bytes).map_err(|_| Error::Crypto)?),
                );
                owner.recovery_sealed = true;
            }
            size = size
                .checked_add(item.value.expose_secret().len())
                .ok_or(Error::Invalid)?;
            if size > LIMIT {
                return Err(Error::BackupLimit);
            }
            let withdrawn = rev
                .withdrawal
                .as_ref()
                .map(|p| p.withdrawn.clone())
                .unwrap_or_default();
            observed.extend(crate::withdrawal::observations(&head, &rev)?);
            let retire =
                authority::prepare_checked(&cluster, &r, &head, &signer, None, None, Some(&rev))?;
            let Some(KvOp::Put { value, .. }) = retire.success.first() else {
                return Err(Error::Invalid);
            };
            records.push(Record {
                withdrawn: Some(withdrawn),
                source: r,
                head: head.modify_revision.0,
                token,
                tombstone: STANDARD.encode(value),
                item,
            });
        }
        if records.is_empty() {
            return Err(Error::MissingRevision);
        }
        // Prove that all of the exported values coexisted at a single read barrier.
        let rows = db
            .kv_get_authoritative_exact_set_async(
                observed.iter().map(|(key, _)| key.clone()).collect(),
            )
            .await
            .map_err(|_| Error::Stale)?
            .value;
        if rows.len() != observed.len()
            || rows.iter().zip(&observed).any(|(entry, (key, revision))| {
                entry
                    .as_ref()
                    .is_none_or(|e| &e.key != key || &e.modify_revision != revision)
            })
        {
            return Err(Error::SourceChanged);
        }
        let backup = Backup {
            format: 1,
            cluster,
            id: Id::generate(),
            owner,
            records,
        };
        Ok(STANDARD.encode(recovery_archive::seal(DOMAIN, backup, &signer, &recipient)?))
    }
    pub(crate) async fn restore_archive(
        &self,
        db: &dyn ClusterAccess,
        store: &ReplicaStore,
        approved: &Id,
        local: Recipient,
        archive: &str,
        recovery: &SecretValue,
    ) -> Result<Vec<(ItemRef, ItemRef)>> {
        let plan = self
            .plan_restore(db, store, approved, local, archive, recovery)
            .await?;
        self.apply_restore(db, store, plan, None).await
    }

    pub(crate) async fn plan_restore(
        &self,
        db: &dyn ClusterAccess,
        store: &ReplicaStore,
        approved: &Id,
        local: Recipient,
        archive: &str,
        recovery: &SecretValue,
    ) -> Result<RestorePlan> {
        let (cluster, node) = self.local_ids()?;
        if &node != approved || archive.len() > LIMIT * 2 {
            return Err(Error::Denied);
        }
        store.check_enrollment(&cluster, &node, &local.member_key)?;
        let recipients = [(node.clone(), local.clone())].into();
        authority::validate_recipients(db, &cluster, &recipients).await?;
        let member = db
            .kv_get_authoritative_async(&cluster_member_key(&node))
            .await
            .map_err(|_| Error::Stale)?
            .value
            .ok_or(Error::Denied)?;
        let membership: sinomo_core::ClusterMemberRecord =
            member.decode().map_err(|_| Error::Denied)?;
        if membership.node_id != node
            || membership.cluster_id != cluster
            || membership.node_public_key != local.member_key
            || !membership.state.is_authorized()
        {
            return Err(Error::Denied);
        }
        let encrypted = STANDARD.decode(archive).map_err(|_| Error::Crypto)?;
        let b: Backup = recovery_archive::open(DOMAIN, &encrypted, recovery, |b: &Backup| b.owner)?;
        if b.format != 1 || b.cluster != cluster || b.records.is_empty() {
            return Err(Error::Denied);
        }
        let signer = store.signer()?;
        let mut tx = KvTxn {
            compares: vec![stamp(&member)],
            success: vec![],
            failure: vec![],
        };
        let mut items = Vec::new();
        let mut seen = BTreeSet::new();
        let mut targets = BTreeSet::new();
        let mut pending = Vec::new();
        let mut destination_checks = Vec::new();
        let mut module_permits = std::collections::BTreeMap::new();
        for mut record in b.records {
            let old = &record.source;
            if old.owner_key != b.owner || !record.item.grants.is_empty() || !seen.insert(old.key())
            {
                return Err(Error::Invalid);
            }
            let source = db
                .kv_get_authoritative_async(&old.key())
                .await
                .map_err(|_| Error::Stale)?
                .value
                .ok_or(Error::Stale)?;
            let tag = format!("/vault/recoveries/{}/{}", b.id, old.item);
            let target = if let Some(owner) = record.item.module_owner.as_mut() {
                let permit = active_module_permit(store, &self.data, &owner.module)?;
                if module_permits
                    .insert(owner.module.clone(), permit.clone())
                    .is_some_and(|previous| previous != permit)
                {
                    return Err(Error::SourceChanged);
                }
                if permit.recipient != owner.isolated_recipient
                    && owner.isolated_recipient.is_some()
                {
                    return Err(Error::Denied);
                }
                owner.namespace = permit.namespace.clone();
                store.restore_target(
                    &b.id,
                    old,
                    Some((
                        &permit.namespace,
                        owner.original_name.as_deref().unwrap_or(&record.item.label),
                    )),
                )?
            } else {
                store.restore_target(&b.id, old, None)?
            };
            if target.reference == *old
                || !targets.insert(target.reference.key())
                || target.reference.owner_key.as_slice() != signer.public_key().as_ref()
            {
                return Err(Error::RecoveryTarget);
            }
            let mut row = RestorePreviewItem {
                label: record.item.label.clone(),
                source: old.clone(),
                replacement: target.reference.clone(),
                already_restored: false,
            };
            tx.compares.push(stamp(&source));
            if let Some(receipt) = db
                .kv_get_authoritative_async(&tag)
                .await
                .map_err(|_| Error::Stale)?
                .value
            {
                let prior: RestoreReceipt = receipt.decode().map_err(|_| Error::Stale)?;
                if (prior.node != node || prior.target != target.reference)
                    || !authority::is_tombstone(&source, &cluster, old)?
                {
                    return Err(Error::Stale);
                }
                let (target_head, _) =
                    authority::resolve(db, &cluster, &target.reference, &node, None).await?;
                tx.compares.extend([stamp(&target_head), stamp(&receipt)]);
                row.already_restored = true;
                items.push(row);
                continue;
            }
            if source.modify_revision.0 != record.head {
                return Err(Error::SourceChanged);
            }
            let original = authority::current(db, &cluster, old).await?;
            let withdrawn = record.withdrawn.unwrap_or_default();
            if withdrawn
                != original
                    .withdrawal
                    .as_ref()
                    .map(|p| p.withdrawn.clone())
                    .unwrap_or_default()
            {
                return Err(Error::SourceChanged);
            }
            crate::withdrawal::fence(&mut tx, &source, &original, &withdrawn)?;
            if original.renewal != record.item.renewal {
                return Err(Error::Stale);
            }
            let tombstone = STANDARD
                .decode(record.tombstone)
                .map_err(|_| Error::Crypto)?;
            authority::verify_recovery_tombstone(&source, &cluster, old, &tombstone)?;
            if let Some(version) = record.token {
                let key = crate::renewal::slot_key(old, original.placement.revision);
                let entry = db
                    .kv_get_authoritative_async(&key)
                    .await
                    .map_err(|_| Error::Stale)?
                    .value
                    .ok_or(Error::Stale)?;
                if entry.modify_revision.0 != version {
                    return Err(Error::SourceChanged);
                }
                tx.compares.push(stamp(&entry));
                tx.success.push(KvOp::Delete { key });
            } else if original.renewal.is_some() {
                return Err(Error::Invalid);
            }
            let reservation = db
                .kv_get_authoritative_async(&target.reference.key())
                .await
                .map_err(|_| Error::Stale)?
                .value;
            if let Some(head) = &reservation {
                if head.key != target.reference.key()
                    || head.version.0 != 1
                    || head.lease_id.is_some()
                    || head.decode::<String>().as_deref().ok() != Some("reserved")
                {
                    return Err(Error::RecoveryTarget);
                }
            }
            destination_checks.push(reservation.as_ref().map(stamp).unwrap_or_else(|| {
                KvCompare::Missing {
                    key: target.reference.key(),
                }
            }));
            tx.compares.push(KvCompare::Missing { key: tag.clone() });
            tx.success.push(KvOp::Put {
                key: old.key(),
                value: tombstone,
                lease_id: None,
            });
            tx.success.push(
                KvOp::put_serde(
                    tag,
                    &RestoreReceipt {
                        node: node.clone(),
                        target: target.reference.clone(),
                    },
                    None,
                )
                .map_err(|_| Error::Invalid)?,
            );
            items.push(row);
            pending.push(PendingItem {
                target,
                reservation,
                item: record.item,
            });
        }
        if !seen.is_disjoint(&targets) {
            return Err(Error::RecoveryTarget);
        }
        verify_projection(db, &tx.compares, &destination_checks).await?;
        let commitment = Zeroizing::new(
            serde_json::to_vec(&(
                "sinomo.vault.restore-review.v1",
                blake3::hash(&encrypted).as_bytes(),
                &cluster,
                &node,
                &local,
                member.modify_revision,
                &module_permits,
                &items,
                &tx.compares,
                &destination_checks,
            ))
            .map_err(|_| Error::Invalid)?,
        );
        let review = *blake3::keyed_hash(store.storage_key()?, &commitment).as_bytes();
        Ok(RestorePlan {
            preview: RestorePreview {
                node,
                items,
                review,
            },
            cluster,
            local,
            tx,
            pending,
            module_permits,
        })
    }

    pub(crate) async fn apply_restore(
        &self,
        db: &dyn ClusterAccess,
        store: &ReplicaStore,
        plan: RestorePlan,
        expected: Option<[u8; 32]>,
    ) -> Result<Vec<(ItemRef, ItemRef)>> {
        if expected.is_some_and(|review| review != plan.preview.review) {
            return Err(Error::RestoreReviewChanged);
        }
        let RestorePlan {
            preview,
            cluster,
            local,
            mut tx,
            pending,
            module_permits,
        } = plan;
        let node = preview.node;
        let recipients = [(node.clone(), local)]
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        let signer = store.signer()?;
        let mut staged = Vec::new();
        for PendingItem {
            target,
            reservation,
            item,
        } in pending
        {
            store.bind_restore_target(&target)?;
            let head = match reservation {
                Some(head) => head,
                None => authority::reserve(db, &target.reference).await?,
            };
            let placement = Placement {
                cluster: cluster.clone(),
                owner_key: target.reference.owner_key,
                item: target.reference.item.clone(),
                revision: 2,
                recipients: recipients.clone(),
            };
            let (rev, envelope) = store.encrypt_owned(&placement, &item, None)?;
            let update = authority::prepare_publish(
                &cluster,
                &target.reference,
                &head,
                &signer,
                Some(rev.clone()),
                None,
            )?;
            staged.push((rev, envelope));
            tx.compares.extend(update.compares);
            tx.success.extend(update.success);
        }
        if !tx.success.is_empty() {
            for (rev, envelope) in &staged {
                if let Err(error) = store.accept(&node, rev, envelope) {
                    for (r, _) in &staged {
                        store.discard_staged(r)?;
                    }
                    return Err(error);
                }
            }
            for (module, reviewed) in &module_permits {
                if !active_module_permit(store, &self.data, module)
                    .is_ok_and(|live| live == *reviewed)
                {
                    for (r, _) in &staged {
                        store.discard_staged(r)?;
                    }
                    return Err(Error::RestoreReviewChanged);
                }
            }
            let result = db
                .kv_commit_compact_async(KvTxnRequest::generated(tx))
                .await
                .map_err(|_| Error::UnknownOutcome)?;
            match result.txn_response {
                Some(r) if r.succeeded => (),
                Some(_) => {
                    for (r, _) in &staged {
                        store.discard_staged(r)?;
                    }
                    return Err(Error::SourceChanged);
                }
                None => return Err(Error::UnknownOutcome),
            }
            self.wake.notify_one();
        }
        Ok(preview
            .items
            .into_iter()
            .map(|row| (row.source, row.replacement))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PlacementExt;
    use age::secrecy::ExposeSecret;
    use crate::{
        renewal::tests::Authority,
        test_nodes::{node, Node},
        UseGrant,
    };
    use sinomo_api::vault::{RenewalProtocol, records::GrantLifetime};
    use sinomo_core::ClusterMemberRecord;
    use std::sync::Arc;
    async fn create(db: &Authority, cluster: &Id, n: &Node) -> ItemRef {
        let source = ItemRef::new(&n.store).unwrap();
        let pending = authority::reserve(db, &source).await.unwrap();
        let placement = Placement {
            cluster: cluster.clone(),
            item: source.item.clone(),
            owner_key: source.owner_key,
            revision: 2,
            recipients: [(n.node.clone(), n.local.clone())].into(),
        };
        let grant = UseGrant {
            lifetime: GrantLifetime::Ongoing,
            workload: "component/fixture".into(),
            source: sinomo_api::vault::GrantSource::node(
                n.node.clone(),
                n.local.member_key.clone(),
            ),
            operation: "provider.codex.chat".into(),
            destination: "https://provider.invalid".into(),
        };
        let (base, envelope) = placement
            .encrypt(&Item {
                record: None,
                module_owner: None,
                renewal: Some(RenewalProtocol::Codex),
                label: "private backup label".into(),
                value: SecretValue::new("synthetic-refresh-value".into()),
                grants: [grant].into(),
            })
            .unwrap();
        n.store.accept(&n.node, &base, &envelope).unwrap();
        authority::publish(
            db,
            cluster,
            &source,
            &pending,
            &n.store.signer().unwrap(),
            Some(base),
        )
        .await
        .unwrap();
        source
    }
    #[tokio::test]
    async fn restore_preview_is_read_only_and_approval_is_bound_to_the_complete_archive() {
        let db = Arc::new(Authority::default());
        let cluster = Id::generate();
        let owner = node(db.clone(), &cluster);
        let dest = node(db.clone(), &cluster);
        let first = create(&db, &cluster, &owner).await;
        let second = create(&db, &cluster, &owner).await;
        let recovery = x25519::Identity::generate();
        let recipient = recovery.to_public().to_string();
        let archive = owner
            .service
            .export_archive(
                db.as_ref(),
                &owner.store,
                vec![first.clone(), second.clone()],
                &recipient,
            )
            .await
            .unwrap();
        let other = owner
            .service
            .export_archive(db.as_ref(), &owner.store, vec![second.clone()], &recipient)
            .await
            .unwrap();
        let key = SecretValue::new(recovery.to_string().expose_secret().into());
        let plan = |archive| {
            dest.service.plan_restore(
                db.as_ref(),
                &dest.store,
                &dest.node,
                dest.local.clone(),
                archive,
                &key,
            )
        };
        let original_revision = db.0.lock().unwrap().revision();
        let sqlite = dest.store.connect(false).unwrap();
        let version = || {
            sqlite
                .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
                .unwrap()
        };
        let before = version();
        let preview = plan(&archive).await.unwrap().preview;
        assert_eq!(preview.node, dest.node);
        assert_eq!(
            preview.items.iter().map(|i| &i.source).collect::<Vec<_>>(),
            vec![&first, &second]
        );
        assert!(
            preview
                .items
                .iter()
                .all(|i| !i.already_restored && i.label == "private backup label")
        );
        assert_ne!(preview.items[0].replacement, preview.items[1].replacement);
        let json = serde_json::to_string(&preview).unwrap();
        for forbidden in [
            "synthetic-refresh-value",
            "component/fixture",
            "https://provider.invalid",
            key.expose_secret(),
        ] {
            assert!(!json.contains(forbidden));
        }
        assert!(preview == plan(&archive).await.unwrap().preview);
        let swapped = plan(&other).await.unwrap();
        assert!(matches!(
            dest.service
                .apply_restore(db.as_ref(), &dest.store, swapped, Some(preview.review))
                .await,
            Err(Error::RestoreReviewChanged)
        ));
        let raw =
            Zeroizing::new(age::decrypt(&recovery, &STANDARD.decode(&archive).unwrap()).unwrap());
        let mut legacy: recovery_archive::Signed<Backup> = serde_json::from_slice(&raw).unwrap();
        for record in &mut legacy.backup.records {
            record.withdrawn = None;
        }
        legacy.signature = owner
            .store
            .signer()
            .unwrap()
            .sign(&recovery_archive::message(DOMAIN, &legacy.backup).unwrap())
            .as_ref()
            .to_vec();
        let old_bytes = Zeroizing::new(serde_json::to_vec(&legacy).unwrap());
        assert!(
            !std::str::from_utf8(&old_bytes)
                .unwrap()
                .contains("\"withdrawn\"")
        );
        let legacy_archive =
            STANDARD.encode(age::encrypt(&recovery.to_public(), &old_bytes).unwrap());
        let legacy_plan = plan(&legacy_archive).await.unwrap();
        assert!(legacy_plan.preview.items == preview.items);
        assert_ne!(legacy_plan.preview.review, preview.review);
        assert_eq!(version(), before);
        assert_eq!(db.0.lock().unwrap().revision(), original_revision);

        let actual = dest
            .service
            .apply_restore(
                db.as_ref(),
                &dest.store,
                plan(&archive).await.unwrap(),
                Some(preview.review),
            )
            .await
            .unwrap();
        let expected = preview
            .items
            .iter()
            .map(|i| (i.source.clone(), i.replacement.clone()))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let replay = plan(&archive).await.unwrap().preview;
        assert!(replay.items.iter().all(|i| i.already_restored));
        assert_eq!(
            replay
                .items
                .iter()
                .map(|i| i.replacement.clone())
                .collect::<Vec<_>>(),
            actual.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()
        );
        let after = db.0.lock().unwrap().revision();
        assert_eq!(
            dest.service
                .apply_restore(
                    db.as_ref(),
                    &dest.store,
                    plan(&archive).await.unwrap(),
                    Some(replay.review)
                )
                .await
                .unwrap(),
            expected
        );
        assert_eq!(db.0.lock().unwrap().revision(), after);
    }
    #[tokio::test]
    async fn replacement_needs_an_independent_key_and_live_approval_and_retires_exactly_one_refresh_authority()
     {
        let db = Arc::new(Authority::default());
        let cluster = Id::generate();
        let a = node(db.clone(), &cluster);
        let b = node(db.clone(), &cluster);
        let source = create(&db, &cluster, &a).await;
        let recovery = x25519::Identity::generate();
        let archive = a
            .service
            .export_archive(
                db.as_ref(),
                &a.store,
                vec![source.clone()],
                &recovery.to_public().to_string(),
            )
            .await
            .unwrap();
        assert!(
            !STANDARD
                .decode(&archive)
                .unwrap()
                .windows(23)
                .any(|b| b == b"synthetic-refresh-value")
        );
        let password = SecretValue::new(recovery.to_string().expose_secret().into());
        let restore = |approved, pass| {
            b.service.restore_archive(
                db.as_ref(),
                &b.store,
                approved,
                b.local.clone(),
                &archive,
                pass,
            )
        };
        let wrong = SecretValue::new(
            x25519::Identity::generate()
                .to_string()
                .expose_secret()
                .into(),
        );
        assert!(restore(&b.node, &wrong).await.is_err());
        assert!(restore(&a.node, &password).await.is_err());
        assert!(
            authority::current(db.as_ref(), &cluster, &source)
                .await
                .is_ok()
        );
        let membership_key = cluster_member_key(&b.node);
        let saved =
            db.0.lock()
                .unwrap()
                .get(&membership_key)
                .unwrap()
                .decode::<ClusterMemberRecord>()
                .unwrap();
        db.0.lock().unwrap().delete(&membership_key).unwrap();
        assert!(restore(&b.node, &password).await.is_err());
        db.0.lock()
            .unwrap()
            .put_serde(membership_key, &saved, None)
            .unwrap();
        let mut corrupted = STANDARD.decode(&archive).unwrap();
        let end = corrupted.len() - 1;
        corrupted[end] ^= 1;
        assert!(
            b.service
                .restore_archive(
                    db.as_ref(),
                    &b.store,
                    &b.node,
                    b.local.clone(),
                    &STANDARD.encode(corrupted),
                    &password
                )
                .await
                .is_err()
        );
        let map = restore(&b.node, &password).await.unwrap();
        assert_eq!(map, restore(&b.node, &password).await.unwrap());
        let target = &map[0].1;
        assert!(matches!(
            authority::current(db.as_ref(), &cluster, &source).await,
            Err(Error::Denied)
        ));
        let (head, base) = authority::resolve(db.as_ref(), &cluster, target, &b.node, None)
            .await
            .unwrap();
        assert_eq!(base.placement.recipients.len(), 1);
        let item = b.store.item(&b.node, &base).unwrap();
        assert!(item.grants.is_empty());
        let (_, token) = b
            .service
            .effective_token(db.as_ref(), target, &b.node, &head, &base, Some(&b.store))
            .await
            .unwrap();
        assert_eq!(token.expose_secret(), "synthetic-refresh-value");
        assert!(
            authority::resolve(db.as_ref(), &cluster, target, &a.node, None)
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn revocation_blocks_bulk_restore_without_retiring_any_other_original() {
        let db = Arc::new(Authority::default());
        let cluster = Id::generate();
        let a = node(db.clone(), &cluster);
        let b = node(db.clone(), &cluster);
        let keep = create(&db, &cluster, &a).await;
        let revoke = create(&db, &cluster, &a).await;
        let recovery = x25519::Identity::generate();
        let archive = a
            .service
            .export_archive(
                db.as_ref(),
                &a.store,
                vec![keep.clone(), revoke.clone()],
                &recovery.to_public().to_string(),
            )
            .await
            .unwrap();
        let password = SecretValue::new(recovery.to_string().expose_secret().into());
        let reviewed = b
            .service
            .plan_restore(
                db.as_ref(),
                &b.store,
                &b.node,
                b.local.clone(),
                &archive,
                &password,
            )
            .await
            .unwrap();
        let token = reviewed.preview.review;
        let (head, _) = authority::resolve(db.as_ref(), &cluster, &revoke, &a.node, None)
            .await
            .unwrap();
        authority::publish(
            db.as_ref(),
            &cluster,
            &revoke,
            &head,
            &a.store.signer().unwrap(),
            None,
        )
        .await
        .unwrap();
        let secret = SecretValue::new(recovery.to_string().expose_secret().into());
        assert!(matches!(
            b.service
                .apply_restore(db.as_ref(), &b.store, reviewed, Some(token))
                .await,
            Err(Error::SourceChanged)
        ));
        assert!(
            b.service
                .restore_archive(
                    db.as_ref(),
                    &b.store,
                    &b.node,
                    b.local.clone(),
                    &archive,
                    &secret
                )
                .await
                .is_err()
        );
        assert!(
            authority::current(db.as_ref(), &cluster, &keep)
                .await
                .is_ok()
        );
    }
    #[tokio::test]
    async fn withdrawal_after_preview_fences_restore_without_a_content_edit() {
        let db = Arc::new(Authority::default());
        let cluster = Id::generate();
        let owner = node(db.clone(), &cluster);
        let dest = node(db.clone(), &cluster);
        let source = create(&db, &cluster, &owner).await;
        owner
            .service
            .prepare_device(db.as_ref(), &owner.store, &source, None)
            .await
            .unwrap();
        let recovery = x25519::Identity::generate();
        let key = SecretValue::new(recovery.to_string().expose_secret().into());
        let archive = owner
            .service
            .export_archive(
                db.as_ref(),
                &owner.store,
                vec![source.clone()],
                &recovery.to_public().to_string(),
            )
            .await
            .unwrap();
        let plan = || {
            dest.service.plan_restore(
                db.as_ref(),
                &dest.store,
                &dest.node,
                dest.local.clone(),
                &archive,
                &key,
            )
        };
        let reviewed = plan().await.unwrap();
        let token = reviewed.preview.review;
        let (head, record) = authority::resolve(db.as_ref(), &cluster, &source, &owner.node, None)
            .await
            .unwrap();
        let grant = &record.withdrawal.as_ref().unwrap().grants[0].id;
        crate::withdrawal::withdraw(
            db.as_ref(),
            &record,
            &head,
            grant,
            &owner.node,
            &owner.local.member_key,
            &owner.store.signer().unwrap(),
        )
        .await
        .unwrap();
        assert!(matches!(plan().await, Err(Error::SourceChanged)));
        assert!(matches!(
            dest.service
                .apply_restore(db.as_ref(), &dest.store, reviewed, Some(token))
                .await,
            Err(Error::SourceChanged)
        ));
        let (current, _) = authority::resolve(db.as_ref(), &cluster, &source, &owner.node, None)
            .await
            .unwrap();
        assert_eq!(head.modify_revision, current.modify_revision);
    }

    #[tokio::test]
    async fn a_backup_cannot_replace_a_newer_upstream_refresh() {
        let db = Arc::new(Authority::default());
        let cluster = Id::generate();
        let mut a = node(db.clone(), &cluster);
        let b = node(db.clone(), &cluster);
        let reference = create(&db, &cluster, &a).await;
        let recovery = x25519::Identity::generate();
        let archive = a
            .service
            .export_archive(
                db.as_ref(),
                &a.store,
                vec![reference.clone()],
                &recovery.to_public().to_string(),
            )
            .await
            .unwrap();
        a.service.refresher =
            Arc::new(|_, _| Box::pin(async { Ok(SecretValue::new("new refresh state".into())) }));
        let (head, base) = authority::resolve(db.as_ref(), &cluster, &reference, &a.node, None)
            .await
            .unwrap();
        let (slot, old) = a
            .service
            .effective_token(db.as_ref(), &reference, &a.node, &head, &base, None)
            .await
            .unwrap();
        a.service
            .renew(
                db.as_ref(),
                &reference,
                &head,
                &base,
                &slot,
                &old,
                &a.node,
                &a.local.member_key,
                &a.node,
            )
            .await
            .unwrap();
        let pass = SecretValue::new(recovery.to_string().expose_secret().into());
        assert!(matches!(
            b.service
                .restore_archive(
                    db.as_ref(),
                    &b.store,
                    &b.node,
                    b.local.clone(),
                    &archive,
                    &pass
                )
                .await,
            Err(Error::SourceChanged)
        ));
        assert_eq!(
            a.service
                .effective_token(db.as_ref(), &reference, &a.node, &head, &base, None)
                .await
                .unwrap()
                .1
                .expose_secret(),
            "new refresh state"
        );
    }
    #[tokio::test]
    async fn recovery_preserves_the_isolated_modules_private_recipient_and_requires_new_image_approval()
     {
        let db = Arc::new(Authority::default());
        let cluster = Id::generate();
        let a = node(db.clone(), &cluster);
        let b = node(db.clone(), &cluster);
        let module = "module.fixture";
        let name = "application-key";
        let isolated = x25519::Identity::generate();
        let recipient = isolated.to_public().to_string();
        let digest = format!("blake3:{}", "4".repeat(64));
        a.store
            .approve_module(module, &digest, Some(recipient.clone()), None)
            .unwrap();
        let owner = a.store.module_permit(module).unwrap();
        let source = a
            .store
            .module_reference(&owner.namespace, name, true)
            .unwrap();
        let reserve = authority::reserve(db.as_ref(), &source).await.unwrap();
        let placement = Placement {
            owner_key: source.owner_key,
            item: source.item.clone(),
            cluster: cluster.clone(),
            revision: 2,
            recipients: [(a.node.clone(), a.local.clone())].into(),
        };
        let private = b"independent private module bytes";
        let item = Item {
            label: name.into(),
            grants: Default::default(),
            record: None,
            renewal: None,
            value: SecretValue::new(STANDARD.encode(private)),
            module_owner: Some(sinomo_api::vault::ModuleOwner {
                module: module.into(),
                namespace: owner.namespace,
                original_name: Some(name.into()),
                isolated_recipient: Some(recipient.clone()),
                recovery_sealed: false,
            }),
        };
        let (base, raw) = placement.encrypt(&item).unwrap();
        a.store.accept(&a.node, &base, &raw).unwrap();
        authority::publish(
            db.as_ref(),
            &cluster,
            &source,
            &reserve,
            &a.store.signer().unwrap(),
            Some(base),
        )
        .await
        .unwrap();
        let recovery = x25519::Identity::generate();
        let password = SecretValue::new(recovery.to_string().expose_secret().into());
        let archive = a
            .service
            .export_archive(
                db.as_ref(),
                &a.store,
                vec![source.clone()],
                &recovery.to_public().to_string(),
            )
            .await
            .unwrap();
        let raw = age::decrypt(&recovery, &STANDARD.decode(&archive).unwrap()).unwrap();
        assert!(!raw.windows(private.len()).any(|window| window == private));
        assert!(
            !std::str::from_utf8(&raw)
                .unwrap()
                .contains(&STANDARD.encode(private))
        );
        assert!(
            b.service
                .restore_archive(
                    db.as_ref(),
                    &b.store,
                    &b.node,
                    b.local.clone(),
                    &archive,
                    &password
                )
                .await
                .is_err()
        );
        let image = sinomo_module::NativeDylibModuleLoaderState {
            module_id: sinomo_module::parse_native_dylib_module_id(module).unwrap(),
            artifact_id: None,
            content_hash: digest.clone(),
            replaces_content_hash: None,
            cache_key: "fixture/module".into(),
            library_name: "fixture.so".into(),
            platform_triple: "fixture".into(),
            native_abi_version: 2,
            interface_version: "1.0.0".into(),
            activated_at: "fixture".into(),
            source: "fixture".into(),
        };
        sinomo_module::write_native_dylib_module_loader_state(&b.service.data.root(), &image)
            .unwrap();
        b.store
            .approve_module(module, &digest, Some(recipient), None)
            .unwrap();
        let preview = b
            .service
            .plan_restore(
                db.as_ref(),
                &b.store,
                &b.node,
                b.local.clone(),
                &archive,
                &password,
            )
            .await
            .unwrap()
            .preview;
        let permit = b.store.module_permit(module).unwrap();
        assert!(
            b.store
                .module_reference(&permit.namespace, name, false)
                .is_err()
        );
        // A concurrent module creation can choose an existing random mapping.
        // A fresh preview must show that address before the operator publishes it.
        let historical = b
            .store
            .module_reference(&permit.namespace, name, true)
            .unwrap();
        assert_ne!(historical, preview.items[0].replacement);
        let current = b
            .service
            .plan_restore(
                db.as_ref(),
                &b.store,
                &b.node,
                b.local.clone(),
                &archive,
                &password,
            )
            .await
            .unwrap();
        assert_eq!(current.preview.items[0].replacement, historical);
        assert!(matches!(
            b.service
                .apply_restore(db.as_ref(), &b.store, current, Some(preview.review))
                .await,
            Err(Error::RestoreReviewChanged)
        ));
        let mapped = b
            .service
            .restore_archive(
                db.as_ref(),
                &b.store,
                &b.node,
                b.local.clone(),
                &archive,
                &password,
            )
            .await
            .unwrap();
        let permit = b.store.module_permit(module).unwrap();
        let target = b
            .store
            .module_reference(&permit.namespace, name, false)
            .unwrap();
        assert_eq!(target, mapped[0].1);
        let (_, base) = authority::resolve(db.as_ref(), &cluster, &target, &b.node, None)
            .await
            .unwrap();
        let restored = b.store.item(&b.node, &base).unwrap();
        assert!(restored.module_owner.unwrap().recovery_sealed);
        assert_eq!(
            age::decrypt(
                &isolated,
                &STANDARD.decode(restored.value.expose_secret()).unwrap()
            )
            .unwrap(),
            private
        );
    }
}

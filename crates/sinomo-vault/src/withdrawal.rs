//! Positive permits are created immediately after the signed owner head and its
//! token/one-use slots in the same transaction. Replacing or recreating an
//! active permit cannot restore its original KV creation revision and version.
use super::{
    authority::{self, ItemRefExt},
    Error, Item, ItemRef, Placement, PlacementExt, ReplicaStore, Result, Revision, UseGrant,
};
use sinomo_api::vault::{
    self,
    withdrawal::{CleanupStatus, Directory, ManagedGrant, Manager, Permit, Policy, Removal},
};
use sinomo_core::{
    Id, ClusterMemberRecord,
    kv::{KvCompare, KvEntry, KvOp, KvRevision, KvTxn, KvTxnRequest},
    node::cluster_member_key,
    service::ClusterAccess,
};
use ring::signature::{self, Ed25519KeyPair, KeyPair};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use zeroize::Zeroizing;

fn control_key(r: &ItemRef, id: &Id) -> String {
    format!(
        "{}/withdrawals/{id}",
        r.key().replacen("/vault/items/", "/vault/policy/", 1)
    )
}
fn stamp(key: String, rev: u64) -> KvCompare {
    KvCompare::ModifyRevisionEquals {
        key,
        revision: KvRevision(rev),
    }
}
fn public(key: &Ed25519KeyPair) -> Result<[u8; 32]> {
    key.public_key()
        .as_ref()
        .try_into()
        .map_err(|_| Error::Crypto)
}
fn encode<T: Serialize + ?Sized>(v: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(v).map_err(|_| Error::Invalid)
}

pub(super) fn commitment(nonce: [u8; 32], item: &Item) -> Result<[u8; 32]> {
    Ok(*blake3::keyed_hash(&nonce, &Zeroizing::new(encode(item)?)).as_bytes())
}
pub(super) fn grant_tag(signer: &Ed25519KeyPair, p: &Placement, g: &UseGrant) -> Result<[u8; 32]> {
    let bytes = Zeroizing::new(encode(&(
        "sinomo.vault.private-grant.v2",
        &p.cluster,
        &p.item,
        g,
    ))?);
    Ok(*blake3::hash(signer.sign(&bytes).as_ref()).as_bytes())
}
pub(super) fn retired_module_grants(p: &Policy) -> Vec<[u8; 32]> {
    p.retired_module_grants
        .iter()
        .copied()
        .chain(
            p.grants
                .iter()
                .filter(|g| p.withdrawn.contains_key(&g.id))
                .map(|g| g.tag),
        )
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}
pub(super) fn legacy_replica_permit(revision: &Revision, node: &Id) -> Id {
    let binding = blake3::keyed_hash(&revision.ciphertext_digest, node.as_str().as_bytes());
    Id::derived("sinomo.vault.legacy-holder.v1", binding.as_bytes())
}
impl ReplicaStore {
    pub(crate) fn encrypt_owned(
        &self,
        placement: &Placement,
        item: &Item,
        prior: Option<&Revision>,
    ) -> Result<(Revision, Vec<u8>)> {
        let mut nonce = [0; 32];
        getrandom::fill(&mut nonce).map_err(|_| Error::Entropy)?;
        let (mut next, encrypted) = placement.seal_item(item, Some(nonce))?;
        let signer = self.signer()?;
        if public(&signer)? != placement.owner_key {
            return Err(Error::Denied);
        }
        let old = prior.and_then(|r| r.withdrawal.as_ref());
        let mut policy = Policy {
            commitment: commitment(nonce, item)?,
            ..Default::default()
        };
        for grant in &item.grants {
            let tag = grant_tag(&signer, placement, grant)?;
            let id = old
                .and_then(|p| {
                    p.grants
                        .iter()
                        .find(|g| g.tag == tag && !p.withdrawn.contains_key(&g.id))
                })
                .map_or_else(Id::generate, |g| g.id.clone());
            policy.grants.push(Permit { tag, id });
        }
        for (node, recipient) in &placement.recipients {
            let retained = prior
                .filter(|r| r.placement.recipients.get(node) == Some(recipient))
                .and_then(|r| r.withdrawal.as_ref())
                .and_then(|p| {
                    p.replicas
                        .get(node)
                        .filter(|id| !p.withdrawn.contains_key(*id))
                });
            policy.replicas.insert(
                node.clone(),
                retained
                    .cloned()
                    .or_else(|| {
                        prior
                            .filter(|r| {
                                r.withdrawal.is_none()
                                    && r.placement.recipients.get(node) == Some(recipient)
                            })
                            .map(|r| legacy_replica_permit(r, node))
                    })
                    .unwrap_or_else(Id::generate),
            );
        }
        if let Some(p) = old {
            policy.manager = p.manager.clone();
            policy.withdrawn = p.withdrawn.clone();
            if item.module_owner.is_some() {
                let authorized: BTreeSet<_> = policy.grants.iter().map(|g| g.tag).collect();
                policy.retired_module_grants = retired_module_grants(p)
                    .into_iter()
                    .filter(|tag| !authorized.contains(tag))
                    .collect();
            }
        }
        next.withdrawal = Some(policy);
        Ok((next, encrypted))
    }
}
fn handles(p: &Policy) -> impl Iterator<Item = &Id> {
    p.grants.iter().map(|g| &g.id).chain(p.replicas.values())
}
fn permits<'a>(
    head: &KvEntry,
    r: &'a Revision,
) -> Result<impl Iterator<Item = (&'a Id, u64)> + 'a> {
    let offset = 1
        + u64::from(r.renewal.is_some())
        + r.claims.iter().filter(|s| s.creation.is_none()).count() as u64;
    let first = head
        .modify_revision
        .0
        .checked_add(offset)
        .ok_or(Error::Invalid)?;
    let mut fresh = first;
    let mut rows = Vec::new();
    if let Some(policy) = &r.withdrawal {
        for id in handles(policy) {
            let creation = if let Some(anchor) = policy.anchors.get(id) {
                *anchor
            } else {
                let current = fresh;
                fresh = fresh.checked_add(1).ok_or(Error::Invalid)?;
                current
            };
            rows.push((id, creation));
        }
    }
    Ok(rows.into_iter())
}
pub(super) fn carry(
    head: &KvEntry,
    previous: Option<&Revision>,
    next: &mut Revision,
) -> Result<()> {
    if let (Some(prev), Some(policy)) = (previous, next.withdrawal.as_mut()) {
        let current: BTreeSet<_> = handles(policy).cloned().collect();
        policy.anchors = permits(head, prev)?
            .filter(|(id, _)| current.contains(*id))
            .map(|(id, revision)| (id.clone(), revision))
            .collect();
    }
    Ok(())
}
pub(super) fn initialize(tx: &mut KvTxn, reference: &ItemRef, revision: &Revision) -> Result<()> {
    let Some(policy) = &revision.withdrawal else {
        return Ok(());
    };
    for id in handles(policy).filter(|id| !policy.anchors.contains_key(*id)) {
        let key = control_key(reference, id);
        tx.compares.push(KvCompare::Missing { key: key.clone() });
        tx.success
            .push(KvOp::put_serde(key, &true, None).map_err(|_| Error::Invalid)?);
    }
    Ok(())
}

pub(super) fn fence(
    tx: &mut KvTxn,
    head: &KvEntry,
    r: &Revision,
    observed: &BTreeMap<Id, u64>,
) -> Result<()> {
    for (id, creation) in permits(head, r)? {
        tx.compares.push(stamp(
            control_key(&r.placement.item_ref(), id),
            observed.get(id).copied().unwrap_or(creation),
        ));
    }
    Ok(())
}
#[derive(Serialize, Deserialize)]
struct Withdrawal {
    node: Id,
    key: [u8; 32],
    #[serde(with = "serde_bytes")]
    signature: Vec<u8>,
}
fn permit_message(r: &Revision, id: &Id, creation: u64, node: &Id) -> Result<Vec<u8>> {
    encode(&(
        "sinomo.vault.withdraw.v2",
        &r.placement.cluster,
        r.placement.item_ref(),
        id,
        creation,
        node,
    ))
}
fn valid_action(row: &KvEntry, r: &Revision, id: &Id, creation: u64) -> Result<()> {
    let proof: Withdrawal = row.decode().map_err(|_| Error::Stale)?;
    let manager = r.withdrawal.as_ref().and_then(|p| p.manager.as_ref());
    if row.version.0 != 2
        || (proof.key != r.placement.owner_key
            && !manager.is_some_and(|m| m.node == proof.node && m.signing_key == proof.key))
    {
        return Err(Error::Stale);
    }
    signature::UnparsedPublicKey::new(&signature::ED25519, proof.key)
        .verify(
            &permit_message(r, id, creation, &proof.node)?,
            &proof.signature,
        )
        .map_err(|_| Error::Stale)
}
pub(super) async fn observe(
    db: &dyn ClusterAccess,
    head: &KvEntry,
    r: &mut Revision,
) -> Result<()> {
    let Some(policy) = &r.withdrawal else {
        return Ok(());
    };
    let reference = r.placement.item_ref();
    let mut keys = vec![reference.key()];
    keys.extend(handles(policy).map(|id| control_key(&reference, id)));
    let rows = db
        .kv_get_authoritative_exact_set_async(keys.clone())
        .await
        .map_err(|_| Error::Stale)?
        .value;
    if rows.len() != keys.len() || rows[0].as_ref() != Some(head) {
        return Err(Error::Stale);
    }
    let mut withdrawn = BTreeMap::new();
    for (((id, creation), row), key) in permits(head, r)?.zip(&rows[1..]).zip(&keys[1..]) {
        let row = row.as_ref().ok_or(Error::Stale)?;
        if &row.key != key || row.create_revision.0 != creation || row.lease_id.is_some() {
            return Err(Error::Stale);
        }
        if row.version.0 == 1 && row.decode::<bool>().ok() == Some(true) {
            continue;
        }
        valid_action(row, r, id, creation)?;
        withdrawn.insert(id.clone(), row.modify_revision.0);
    }
    r.withdrawal.as_mut().unwrap().withdrawn = withdrawn;
    Ok(())
}
pub(super) fn pending(r: &Revision) -> bool {
    r.withdrawal
        .as_ref()
        .is_some_and(|p| !p.rekeyed && p.replicas.values().any(|id| p.withdrawn.contains_key(id)))
}
pub(super) fn removed(r: &Revision) -> Vec<Removal> {
    r.withdrawal
        .iter()
        .flat_map(|p| {
            p.replicas.iter().filter_map(|(node, id)| {
                p.withdrawn.contains_key(id).then(|| Removal {
                    id: id.clone(),
                    node: node.clone(),
                    recipient: r.placement.recipients[node].clone(),
                    through: r.placement.revision,
                })
            })
        })
        .collect()
}
pub(super) fn filter_grants(r: &Revision, item: &mut Item) -> Result<()> {
    if let Some(p) = &r.withdrawal {
        if p.grants.len() != item.grants.len() {
            return Err(Error::Stale);
        }
        let mut slots = p.grants.iter();
        item.grants
            .retain(|_| !p.withdrawn.contains_key(&slots.next().unwrap().id));
    }
    Ok(())
}

pub(super) async fn current_member(
    db: &dyn ClusterAccess,
    cluster: &Id,
    who: &Id,
    member_key: &str,
) -> Result<KvEntry> {
    let member = db
        .kv_get_authoritative_async(&cluster_member_key(who))
        .await
        .map_err(|_| Error::Stale)?
        .value
        .ok_or(Error::Denied)?;
    let identity: ClusterMemberRecord = member.decode().map_err(|_| Error::Denied)?;
    if member.key != cluster_member_key(who)
        || &identity.cluster_id != cluster
        || &identity.node_id != who
        || identity.node_public_key != member_key
        || !identity.state.is_authorized()
    {
        return Err(Error::Denied);
    }
    Ok(member)
}
pub(super) async fn withdraw(
    db: &dyn ClusterAccess,
    r: &Revision,
    head: &KvEntry,
    permit: &Id,
    who: &Id,
    member_key: &str,
    signer: &Ed25519KeyPair,
) -> Result<()> {
    withdraw_many(
        db,
        r,
        head,
        std::slice::from_ref(permit),
        who,
        member_key,
        signer,
    )
    .await
}

pub(super) async fn withdraw_many(
    db: &dyn ClusterAccess,
    r: &Revision,
    head: &KvEntry,
    selected: &[Id],
    who: &Id,
    member_key: &str,
    signer: &Ed25519KeyPair,
) -> Result<()> {
    let policy = r.withdrawal.as_ref().ok_or(Error::ReviewChanged)?;
    let key = public(signer)?;
    if key != r.placement.owner_key
        && !policy.manager.as_ref().is_some_and(|m| {
            &m.node == who && m.recipient.member_key == member_key && m.signing_key == key
        })
    {
        return Err(Error::Denied);
    }
    let member = current_member(db, &r.placement.cluster, who, member_key).await?;
    let mut tx = KvTxn {
        compares: vec![
            stamp(head.key.clone(), head.modify_revision.0),
            stamp(member.key, member.modify_revision.0),
        ],
        success: vec![],
        failure: vec![],
    };
    let creations: BTreeMap<_, _> = permits(head, r)?.collect();
    for permit in selected {
        let &creation = creations.get(permit).ok_or(Error::ReviewChanged)?;
        if policy.withdrawn.contains_key(permit) {
            continue;
        }
        let cell = control_key(&r.placement.item_ref(), permit);
        let proof = Withdrawal {
            node: who.clone(),
            key,
            signature: signer
                .sign(&permit_message(r, permit, creation, who)?)
                .as_ref()
                .to_vec(),
        };
        tx.compares.push(stamp(cell.clone(), creation));
        tx.success
            .push(KvOp::put_serde(cell, &proof, None).map_err(|_| Error::Invalid)?);
    }
    if tx.success.is_empty() {
        return Ok(());
    }
    commit(db, tx).await
}
async fn commit(db: &dyn ClusterAccess, tx: KvTxn) -> Result<()> {
    match db
        .kv_commit_compact_async(KvTxnRequest::generated(tx))
        .await
        .map_err(|_| Error::UnknownOutcome)?
        .txn_response
    {
        Some(r) if r.succeeded => Ok(()),
        Some(_) => Err(Error::ReviewChanged),
        None => Err(Error::UnknownOutcome),
    }
}

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
mod directory;
mod rekey;
mod cleanup;
#[cfg(test)]
mod tests;
pub(crate) use directory::Packet;
pub(crate) use rekey::effective;
fn verify_member(key: &str, bytes: &[u8], proof: &[u8]) -> Result<()> {
    signature::UnparsedPublicKey::new(
        &signature::ED25519,
        URL_SAFE_NO_PAD.decode(key).map_err(|_| Error::Denied)?,
    )
    .verify(bytes, proof)
    .map_err(|_| Error::Denied)
}
pub(super) fn effect_epoch(head: &KvEntry, r: &Revision) -> u64 {
    r.withdrawal.as_ref().map_or(r.placement.revision, |p| {
        p.withdrawn
            .values()
            .copied()
            .max()
            .unwrap_or(head.modify_revision.0)
    })
}
pub(super) fn observations(head: &KvEntry, r: &Revision) -> Result<Vec<(String, KvRevision)>> {
    let reference = r.placement.item_ref();
    Ok(permits(head, r)?
        .map(|(id, creation)| {
            (
                control_key(&reference, id),
                KvRevision(
                    r.withdrawal
                        .as_ref()
                        .and_then(|p| p.withdrawn.get(id).copied())
                        .unwrap_or(creation),
                ),
            )
        })
        .collect())
}

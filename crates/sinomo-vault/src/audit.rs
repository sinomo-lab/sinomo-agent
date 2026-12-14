use crate::{Error, ItemRef, ReplicaStore, Result, crypto};
use rusqlite::params;
use sinomo_api::vault::records::AuditEvent;
use sinomo_core::Id;
use zeroize::Zeroizing;

pub(crate) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|v| i64::try_from(v.as_secs()).ok())
        .unwrap_or(0)
}
impl ReplicaStore {
    fn audit_db(&self) -> Result<rusqlite::Connection> {
        let db = self.connect(false)?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS audit(seq INTEGER PRIMARY KEY,id TEXT UNIQUE NOT NULL,data BLOB NOT NULL);")?;
        Ok(db)
    }
    pub(crate) fn audit(&self, entry: &AuditEvent) -> Result<()> {
        let id = Id::generate();
        let bytes = Zeroizing::new(serde_json::to_vec(entry).map_err(|_| Error::Invalid)?);
        let data = crypto::seal(self.storage_key()?, id.as_str().as_bytes(), &bytes)?;
        let mut db = self.audit_db()?;
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO audit(id,data) VALUES(?1,?2)",
            params![id.as_str(), data],
        )?;
        tx.execute(
            "DELETE FROM audit WHERE seq<=(SELECT max(seq)-256 FROM audit)",
            [],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn recent(&self, reference: &ItemRef) -> Result<Vec<AuditEvent>> {
        let db = self.audit_db()?;
        let mut query = db.prepare("SELECT id,data FROM audit ORDER BY seq DESC LIMIT 256")?;
        let rows = query.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;
        let mut events = Vec::new();
        for row in rows {
            let (id, sealed) = row?;
            let raw = crypto::open(self.storage_key()?, id.as_bytes(), &sealed)?;
            let entry: AuditEvent = serde_json::from_slice(&raw).map_err(|_| Error::Crypto)?;
            if &entry.reference == reference {
                events.push(entry);
            }
        }
        events.extend(self.recent_records(reference)?);
        events.sort_by_key(|e| std::cmp::Reverse(e.time));
        events.truncate(256);
        Ok(events)
    }
}

use crate::{authority, service::VaultService};
use sinomo_api::vault::{self, OperatorCommand, ItemEdit, records::AuditQuery};
use sinomo_core::service::ClusterAccess;
use ring::signature::KeyPair;
pub(crate) fn change(command: &OperatorCommand) -> Option<(Option<ItemRef>, &'static str)> {
    Some(match command {
        OperatorCommand::WithdrawPermit { reference, .. } => {
            (Some(reference.clone()), "vault.access.withdraw")
        }
        OperatorCommand::PrepareWithdrawalDevice { reference, .. } => {
            (Some(reference.clone()), "vault.withdrawal.authorize")
        }
        OperatorCommand::DisableWithdrawalDevice { reference } => {
            (Some(reference.clone()), "vault.withdrawal.disable")
        }
        OperatorCommand::ConnectProvider { .. } => (None, "vault.provider.connect"),
        OperatorCommand::Create { .. } => (None, "vault.item.create"),
        OperatorCommand::ImportProvider { .. } => (None, "vault.item.import"),
        OperatorCommand::ReviewGrant {
            reference, revoke, ..
        } => (
            Some(reference.clone()),
            if *revoke {
                "vault.grant.revoke"
            } else {
                "vault.grant.approve"
            },
        ),
        OperatorCommand::Grant { reference, .. } => {
            (Some(reference.clone()), "vault.grant.approve")
        }
        OperatorCommand::Edit { reference, change } => (
            Some(reference.clone()),
            match change {
                ItemEdit::Approve { .. } => "vault.replica.approve",
                ItemEdit::Remove { .. } => "vault.replica.remove",
                ItemEdit::SetProviderSharing { scopes, .. } if scopes.is_empty() => {
                    "vault.provider.unshare"
                }
                ItemEdit::SetProviderSharing { .. } => "vault.provider.share",
                ItemEdit::Revoke(_) => "vault.grant.revoke",
                ItemEdit::SetField { .. } | ItemEdit::ReplaceLogin(_) | ItemEdit::Rotate(_) => {
                    "vault.item.rotate"
                }
                ItemEdit::Rename(_) => "vault.item.rename",
            },
        ),
        OperatorCommand::Delete { reference } => (Some(reference.clone()), "vault.item.delete"),
        OperatorCommand::SetReveal {
            reference, allow, ..
        } => (
            Some(reference.clone()),
            if *allow {
                "vault.reveal.approve"
            } else {
                "vault.reveal.revoke"
            },
        ),
        OperatorCommand::RevealField { reference, .. } | OperatorCommand::Reveal { reference } => {
            (Some(reference.clone()), "vault.item.reveal")
        }
        _ => return None,
    })
}
impl VaultService {
    pub(crate) async fn collect_audit(
        &self,
        cluster: &dyn ClusterAccess,
        store: &ReplicaStore,
        reference: &ItemRef,
    ) -> Result<(Vec<AuditEvent>, Vec<Id>)> {
        let (id, local) = self.local_ids()?;
        let signer = store.signer()?;
        if signer.public_key().as_ref() != reference.owner_key {
            return Err(Error::Denied);
        }
        let mut rows = store.recent(reference)?;
        let mut missing = Vec::new();
        // Tombstoned records can still have local audit history.
        let head = match authority::current(cluster, &id, reference).await {
            Ok(h) => h,
            Err(Error::Denied) => return Ok((rows, missing)),
            Err(e) => return Err(e),
        };
        for target in head.placement.recipients.keys().filter(|t| **t != local) {
            let mut query = AuditQuery {
                receipt: None,
                reference: reference.clone(),
                cluster: id.clone(),
                origin: local.clone(),
                executor: target.clone(),
                at: now(),
                nonce: Id::generate(),
                signature: vec![],
            };
            query.signature = signer
                .sign(&query.message().map_err(|_| Error::Invalid)?)
                .as_ref()
                .to_vec();
            match self
                .protected_rpc::<_, Vec<AuditEvent>>(
                    target,
                    vault::AUDIT_QUERY,
                    query,
                    std::time::Duration::from_secs(3),
                )
                .await
            {
                Ok(remote) => rows.extend(
                    remote
                        .into_iter()
                        .filter(|e| e.reference == *reference && e.executor == *target),
                ),
                Err(_) => missing.push(target.clone()),
            }
        }
        rows.sort_by_key(|e| std::cmp::Reverse(e.time));
        rows.truncate(256);
        Ok((rows, missing))
    }
    pub(crate) async fn peer_audit(
        &self,
        cluster: &dyn ClusterAccess,
        query: AuditQuery,
        peer: &Id,
        key: &str,
    ) -> Result<Vec<AuditEvent>> {
        if query.receipt.is_some() {
            return Err(Error::Denied);
        }
        self.verify_audit_query(cluster, &query, peer, key).await?;
        self.live
            .lock()
            .map_err(|_| Error::Storage)?
            .store
            .recent(&query.reference)
    }
    pub(super) async fn verify_audit_query(
        &self,
        cluster: &dyn ClusterAccess,
        query: &AuditQuery,
        peer: &Id,
        key: &str,
    ) -> Result<()> {
        let (id, node) = self.local_ids()?;
        if query.cluster != id
            || query.executor != node
            || query.origin != *peer
            || now().abs_diff(query.at) > 60
        {
            return Err(Error::Denied);
        }
        ring::signature::UnparsedPublicKey::new(
            &ring::signature::ED25519,
            query.reference.owner_key,
        )
        .verify(
            &query.message().map_err(|_| Error::Invalid)?,
            &query.signature,
        )
        .map_err(|_| Error::Denied)?;
        let (_, rev) =
            authority::resolve(cluster, &id, &query.reference, &node, Some((peer, key))).await?;
        let live = self.live.lock().map_err(|_| Error::Storage)?;
        live.store
            .check_enrollment(&id, &node, &rev.placement.recipients[&node].member_key)?;
        Ok(())
    }
}

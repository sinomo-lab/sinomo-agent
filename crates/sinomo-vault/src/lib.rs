//! Trusted custody of encrypted credential revisions.
#[cfg(feature = "service")]
mod authority;
#[cfg(feature = "service")]
mod catalog;
#[cfg(feature = "service")]
mod withdrawal;
#[cfg(all(test, feature = "service"))]
mod test_nodes;
#[cfg(feature = "service")]
mod claims;
mod records;
mod local_records;
mod local_recovery;
mod recovery_archive;
#[cfg(feature = "service")]
mod publication;
#[cfg(feature = "service")]
mod reveal;
#[cfg(feature = "service")]
mod record_receipts;
#[cfg(feature = "service")]
mod audit;
#[cfg(feature = "service")]
mod backup;
mod crypto;
#[cfg(feature = "service")]
mod cutover;
#[cfg(feature = "service")]
mod migration;
#[cfg(feature = "service")]
mod provider;
#[cfg(feature = "service")]
mod module_bridge;
#[cfg(feature = "service")]
mod module_ops;
#[cfg(feature = "service")]
pub use module_bridge::ModuleVaultHost;
#[cfg(feature = "service")]
mod renewal;
#[cfg(feature = "service")]
mod sync;
#[cfg(feature = "service")]
mod usage;
pub use sinomo_api::vault::{Item, ItemRef, Placement, Recipient, Revision, SecretValue, UseGrant};
#[cfg(feature = "service")]
mod service;
mod store;
#[cfg(feature = "service")]
pub use service::{component_factory, register_storage_paths};

use serde::{Deserialize, Serialize};
use sinomo_core::Id;
#[cfg(feature = "service")]
use std::collections::BTreeSet;
pub use store::ReplicaStore;
#[cfg(feature = "service")]
use zeroize::Zeroizing;

pub type CredentialRefresher = dyn for<'a> Fn(
        sinomo_api::vault::RenewalProtocol,
        &'a SecretValue,
    ) -> sinomo_api::vault::CredentialRefreshFuture<'a>
    + Send
    + Sync;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Serialize, Deserialize, thiserror::Error)]
pub enum Error {
    #[error("There are no local items to back up.")]
    NoLocalItems,
    #[error("Choose one field to reveal. For a login choose username or password.")]
    ChooseField,
    #[error("Cluster publication in progress. Resume or cancel publication on the owning device.")]
    PublicationPending,
    #[error(
        "The provider account or its credential binding changed. Refresh Providers and try again."
    )]
    BindingChanged,
    #[error("Review and connect the account's current provider destinations before sharing it.")]
    UnapprovedProviderDestination,
    #[error("The credential changed. Reopen the library and review its current access.")]
    ReviewChanged,
    #[error("backup exceeds the archive limit; select fewer items")]
    BackupLimit,
    #[error("restore requires a fresh destination binding")]
    RecoveryTarget,
    #[error("The restore changed. Preview the archive again before approving.")]
    RestoreReviewChanged,
    #[error("credential vault is locked")]
    Locked,
    #[error("credential vault has already been initialized")]
    AlreadyInitialized,
    #[error("credential vault has not been initialized")]
    NotInitialized,
    #[error("credential vault identity or encrypted data could not be verified")]
    Crypto,
    #[error("credential vault entropy source is unavailable")]
    Entropy,
    #[error("a nonempty vault passphrase of at most 4096 bytes is required")]
    Passphrase,
    #[error("vault recipient is invalid or unapproved")]
    InvalidRecipient,
    #[error("replica access withdrawn; re-encryption pending")]
    RekeyPending,
    #[error(
        "withdrawal device authorized; private directory delivery pending. Unlock the receiving device and retry preparation."
    )]
    DirectoryPending,
    #[error("credential revision has not been synchronized")]
    MissingRevision,
    #[error("credential vault authority is unavailable or stale")]
    Stale,
    #[error("credential vault access denied")]
    Denied,
    #[error("no ready credential replica")]
    Unavailable,
    #[error("credential operation outcome is unknown")]
    UnknownOutcome,
    #[error("Credential operation outcome unknown. Check receipt {0} before submitting again.")]
    RecordUnknown(Id),
    #[error("Credential operation was not submitted (receipt {0}).")]
    RecordNotApplied(Id),
    #[error("credential destination returned HTTP {0}")]
    Upstream(u16),
    #[error("the source credential or its approved recipients changed")]
    SourceChanged,
    #[error(
        "every Raft voter must be reachable and support the vault writer protocol before cutover"
    )]
    LegacyWriter,
    #[error("every retained inline provider credential needs a verified vault binding")]
    MissingBinding,
    #[error("provider authentication must be reconnected")]
    Reauthenticate,
    #[error("an OAuth refresh is in progress or awaiting reconciliation")]
    RefreshPending,
    #[error("invalid credential vault record")]
    Invalid,
    #[error("credential vault storage is unavailable")]
    Storage,
}

impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self::Storage
    }
}

#[derive(Serialize, Deserialize)]
#[cfg(feature = "service")]
struct ProtectedItem<T> {
    format: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    nonce: Option<[u8; 32]>,
    placement: Placement,
    item: T,
}

const MAX_RECORD_BYTES: usize = 1024 * 1024;
#[cfg(feature = "service")]
const MAX_ENVELOPE_BYTES: usize = MAX_RECORD_BYTES + 64 * 1024;

#[cfg(feature = "service")]
trait PlacementExt {
    fn validate(&self) -> Result<()>;
    fn encrypt(&self, item: &Item) -> Result<(Revision, Vec<u8>)> {
        self.seal_item(item, None)
    }
    fn seal_item(&self, item: &Item, nonce: Option<[u8; 32]>) -> Result<(Revision, Vec<u8>)>;
}
#[cfg(feature = "service")]
impl PlacementExt for Placement {
    fn validate(&self) -> Result<()> {
        if self.revision == 0
            || self.recipients.is_empty()
            || self.recipients.len() > crypto::MAX_RECIPIENTS
        {
            return Err(Error::Invalid);
        }
        let distinct: BTreeSet<_> = self.recipients.values().map(|r| &r.wrapping_key).collect();
        if distinct.len() != self.recipients.len() {
            return Err(Error::InvalidRecipient);
        }
        Ok(())
    }

    fn seal_item(&self, item: &Item, nonce: Option<[u8; 32]>) -> Result<(Revision, Vec<u8>)> {
        self.validate()?;
        crate::records::validate_record(item)?;
        let content = ProtectedItem {
            format: 1,
            nonce,
            placement: self.clone(),
            item,
        };
        let encoded = Zeroizing::new(serde_json::to_vec(&content).map_err(|_| Error::Invalid)?);
        if encoded.len() > MAX_RECORD_BYTES {
            return Err(Error::Invalid);
        }
        let envelope = crypto::encrypt_for_recipients(
            self.recipients.values().map(|r| &r.wrapping_key),
            &encoded,
        )?;
        let mut claims: Vec<_> = item
            .grants
            .iter()
            .filter_map(|g| match &g.lifetime {
                sinomo_api::vault::records::GrantLifetime::Once(id) => {
                    Some(sinomo_api::vault::records::ClaimSlot {
                        id: id.clone(),
                        creation: None,
                    })
                }
                _ => None,
            })
            .collect();
        claims.sort_by(|a, b| a.id.cmp(&b.id));
        if claims.windows(2).any(|pair| pair[0].id == pair[1].id) {
            return Err(Error::Invalid);
        }
        let revision = Revision {
            withdrawal: None,
            claims,
            delegated: item.record.is_some()
                && item
                    .grants
                    .iter()
                    .any(|g| g.operation != sinomo_api::vault::HUMAN_REVEAL),
            renewal: item.renewal,
            placement: self.clone(),
            ciphertext_digest: *blake3::hash(&envelope).as_bytes(),
        };
        Ok((revision, envelope))
    }
}

#[cfg(feature = "service")]
trait RevisionExt {
    fn open_content(
        &self,
        keys: &crypto::Keys,
        node: &Id,
        envelope: &[u8],
    ) -> Result<ProtectedItem<Item>>;
    fn decode(&self, keys: &crypto::Keys, node: &Id, envelope: &[u8]) -> Result<Item>;
}
#[cfg(feature = "service")]
impl RevisionExt for Revision {
    fn decode(&self, keys: &crypto::Keys, node: &Id, envelope: &[u8]) -> Result<Item> {
        let content = self.open_content(keys, node, envelope)?;
        let mut item = content.item;
        withdrawal::filter_grants(self, &mut item)?;
        Ok(item)
    }
    fn open_content(
        &self,
        keys: &crypto::Keys,
        node: &Id,
        envelope: &[u8],
    ) -> Result<ProtectedItem<Item>> {
        self.placement.validate()?;
        if self.placement.recipients.get(node).map(|r| &r.wrapping_key)
            != Some(&keys.identity.to_public().to_string())
        {
            return Err(Error::InvalidRecipient);
        }
        if envelope.len() > MAX_ENVELOPE_BYTES
            || blake3::hash(envelope).as_bytes() != &self.ciphertext_digest
        {
            return Err(Error::Stale);
        }
        let plain =
            Zeroizing::new(age::decrypt(&keys.identity, envelope).map_err(|_| Error::Crypto)?);
        if plain.len() > MAX_RECORD_BYTES {
            return Err(Error::Invalid);
        }
        let content: ProtectedItem<Item> =
            serde_json::from_slice(&plain).map_err(|_| Error::Invalid)?;
        if content.format != 1
            || content.placement != self.placement
            || content.item.renewal != self.renewal
        {
            return Err(Error::Stale);
        }
        if let Some(p) = &self.withdrawal
            && withdrawal::commitment(content.nonce.ok_or(Error::Stale)?, &content.item)?
                != p.commitment
        {
            return Err(Error::Stale);
        }
        Ok(content)
    }
}

#[cfg(all(test, feature = "service"))]
mod tests {
    use super::*;
    use sinomo_core::local::SinomoDataDir;

    #[test]
    fn approved_transfer_survives_restart_and_excludes_other_recipients() {
        let tmp = tempfile::tempdir().unwrap();
        let data_a = SinomoDataDir::new(tmp.path().join("a"));
        let data_b = SinomoDataDir::new(tmp.path().join("b"));
        let mut a = ReplicaStore::new(&data_a);
        let mut b = ReplicaStore::new(&data_b);
        let node_a = Id::generate();
        let node_b = Id::generate();
        let a_key = Recipient {
            enrollment_signature: vec![],
            member_key: "member A".into(),
            wrapping_key: a.initialize(b"test passphrase A").unwrap(),
        };
        let b_key = Recipient {
            enrollment_signature: vec![],
            member_key: "member B".into(),
            wrapping_key: b.initialize(b"test passphrase B").unwrap(),
        };
        let placement = Placement {
            owner_key: [1; 32],
            cluster: Id::generate(),
            item: Id::generate(),
            revision: 1,
            recipients: [(node_a.clone(), a_key.clone()), (node_b.clone(), b_key)].into(),
        };
        let secret = "synthetic-vault-test-credential";
        let item = Item {
            record: None,
            module_owner: None,
            renewal: None,
            label: "private account label".into(),
            value: SecretValue::new(secret.into()),
            grants: BTreeSet::new(),
        };
        let (revision, envelope) = placement.encrypt(&item).unwrap();
        a.accept(&node_a, &revision, &envelope).unwrap();
        b.accept(&node_b, &revision, &a.envelope(&revision).unwrap())
            .unwrap();
        assert_eq!(
            b.item(&node_b, &revision).unwrap().value.expose_secret(),
            secret
        );
        let mut changed = revision.clone();
        changed.placement.revision += 1;
        assert!(b.accept(&node_b, &changed, &envelope).is_err());
        let exclusive = Placement {
            recipients: [(node_a.clone(), a_key)].into(),
            revision: 2,
            ..placement
        };
        let (other, encrypted) = exclusive.encrypt(&item).unwrap();
        assert!(b.accept(&node_b, &other, &encrypted).is_err());
        for file in std::fs::read_dir(data_b.vault_dir()).unwrap() {
            let bytes = std::fs::read(file.unwrap().path()).unwrap();
            for value in [secret, "private account label", "test passphrase B"] {
                assert!(!bytes.windows(value.len()).any(|x| x == value.as_bytes()));
            }
        }
        b.lock();
        assert!(matches!(b.item(&node_b, &revision), Err(Error::Locked)));
        let mut restarted = ReplicaStore::new(&data_b);
        assert!(restarted.unlock(b"wrong").is_err());
        restarted.unlock(b"test passphrase B").unwrap();
        assert_eq!(
            restarted
                .item(&node_b, &revision)
                .unwrap()
                .value
                .expose_secret(),
            secret
        );
        restarted.purge(&revision.placement.item_ref()).unwrap();
        assert!(matches!(
            restarted.item(&node_b, &revision),
            Err(Error::MissingRevision)
        ));
    }
}

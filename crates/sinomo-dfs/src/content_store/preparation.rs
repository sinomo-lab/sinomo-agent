//! Generic current-format import coverage. No legacy filenames or codecs live here.
use super::*;

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
#[serde(tag = "state", rename_all = "kebab-case", deny_unknown_fields)]
pub(super) enum ContentInventoryState {
    Pending { identity: String },
    Complete { identity: String },
}

impl ContentInventoryState {
    pub(super) fn valid_identity(&self) -> bool {
        let identity = match self {
            Self::Pending { identity } | Self::Complete { identity } => identity,
        };
        !identity.is_empty() && identity.len() <= 1024 && !identity.contains('\0')
    }
}

pub(super) fn require_pending_inventory(
    sentinel: &ContentStoreReservationBatchSentinel,
    identity: &str,
) -> Result<()> {
    if !matches!(&sentinel.inventory, Some(ContentInventoryState::Pending { identity: actual }) if actual == identity)
    {
        return Err(ContentStoreError::InvalidContentLayout {
            message: "current content import no longer owns its exact pending inventory".into(),
        });
    }
    Ok(())
}

fn pending(root: &Path) -> ContentStoreError {
    ContentStoreError::StoragePreparationPending {
        root: root.to_owned(),
        processed_records: 0,
    }
}

fn preparation_error(error: crate::MetadataBackendError) -> ContentStoreError {
    match error {
        crate::MetadataBackendError::StoragePreparationPending {
            root,
            processed_records,
        } => ContentStoreError::StoragePreparationPending {
            root,
            processed_records,
        },
        crate::MetadataBackendError::Io { path, source } => ContentStoreError::Io { path, source },
        error => ContentStoreError::InvalidContentLayout {
            message: error.to_string(),
        },
    }
}

impl LocalContentStore {
    /// Opaque current-root identity. It grants no authority and does not imply
    /// complete inventory; import checkpoints bind it to detect root replacement.
    pub fn store_incarnation(&self) -> Result<String> {
        let _owner = self.content_mutation_guard()?;
        self.inline_sentinel_unlocked()?
            .map(|sentinel| sentinel.store_incarnation)
            .ok_or_else(|| ContentStoreError::InvalidContentLayout {
                message: "current content store has no incarnation header".into(),
            })
    }

    /// Current coverage DATA, not authority to release references or collect bytes.
    pub fn inventory_import_pending(&self) -> Result<Option<String>> {
        let _owner = self.content_mutation_guard()?;
        self.pending_inventory_under_owner()
    }

    fn pending_inventory_under_owner(&self) -> Result<Option<String>> {
        Ok(self
            .inline_sentinel_unlocked()?
            .and_then(|sentinel| match sentinel.inventory {
                Some(ContentInventoryState::Pending { identity }) => Some(identity),
                _ => None,
            }))
    }

    /// Observe exact completed coverage without changing it. Fresh current
    /// storage with no import lineage does not prove any requested import.
    pub fn inventory_import_completed(&self, identity: &str) -> Result<bool> {
        let _owner = self.content_mutation_guard()?;
        Ok(self.inline_sentinel_unlocked()?.is_some_and(|sentinel|
            matches!(sentinel.inventory, Some(ContentInventoryState::Complete { identity: actual }) if actual == identity)))
    }

    fn request_content_preparation(&self, scope: crate::DfsStoragePreparationScope) -> Result<()> {
        // No content mutation/reservation guard is retained across this boundary.
        // The callback schedules/observes the existing owner; it never converts.
        crate::storage_preparation::prepare_storage_root_before_open(&self.root, &scope)
            .map_err(preparation_error)
    }

    pub(super) fn prepare_version_if_missing(&self, object_id: &str, version: &str) -> Result<()> {
        // No catalog data is read when the import is complete. Share
        // the lifecycle fence with physical appends during that check.
        if let Some(_lease) = self.inline_lifecycle_read()?
            && self.pending_inventory_under_owner()?.is_none()
        {
            return Ok(());
        }
        let needed = {
            let _owner = self.content_mutation_guard()?;
            // Only a pending import can supply missing data. Otherwise leave
            // the catalog lookup to the actual read or mutation under its owner.
            self.pending_inventory_under_owner()?.is_some()
                && self.inline_version_state(object_id, version)?.is_none()
        };
        if needed {
            self.request_content_preparation(crate::DfsStoragePreparationScope::ContentVersion {
                object_id: object_id.to_owned(),
                version: version.to_owned(),
            })?;
        }
        Ok(())
    }

    pub(super) fn prepare_blob_if_missing(&self, hash: &str) -> Result<()> {
        if hash == intrinsic_empty_content_hash() {
            return Ok(());
        }
        // No catalog data is read when the import is complete. Share
        // the lifecycle fence with physical appends during that check.
        if let Some(_lease) = self.inline_lifecycle_read()?
            && self.pending_inventory_under_owner()?.is_none()
        {
            return Ok(());
        }
        let needed = {
            let owner = self.content_mutation_guard()?;
            self.pending_inventory_under_owner()?.is_some()
                && matches!(
                    self.lookup_inline_blob(hash, &owner)?,
                    InlineBlobLookup::Untracked
                )
                && !self.blob_path(hash)?.is_file()
        };
        if needed {
            self.request_content_preparation(crate::DfsStoragePreparationScope::ContentBlob {
                hash: hash.to_owned(),
            })?;
        }
        Ok(())
    }

    /// Recheck after acquiring the existing content owner. Scheduling is
    /// outside that lock; a new import must not race destructive work after
    /// its earlier readiness observation.
    pub(super) fn require_complete_inventory_under_owner(&self) -> Result<()> {
        if self.pending_inventory_under_owner()?.is_some() {
            return Err(pending(&self.root));
        }
        Ok(())
    }

    pub(super) fn require_complete_content_inventory(&self) -> Result<()> {
        if self.inventory_import_pending()?.is_none() {
            return Ok(());
        }
        self.request_content_preparation(crate::DfsStoragePreparationScope::ContentInventory)?;
        // Callback Ready alone cannot erase persisted incomplete coverage.
        if self.inventory_import_pending()?.is_some() {
            return Err(pending(&self.root));
        }
        Ok(())
    }

    pub(super) fn prepare_content_object_inventory(&self, object_id: &str) -> Result<()> {
        if self.inventory_import_pending()?.is_some() {
            self.request_content_preparation(crate::DfsStoragePreparationScope::ContentObject {
                object_id: object_id.to_owned(),
            })?;
        }
        Ok(())
    }

    pub(super) fn prepare_patch_units(
        &self,
        object_id: &str,
        base: &str,
        target: &str,
        identity: Option<&ContentVersionIdentity>,
    ) -> Result<()> {
        self.prepare_version_if_missing(object_id, base)?;
        self.prepare_version_if_missing(object_id, target)?;
        if let Some(identity) = identity {
            let current = {
                let _owner = self.content_mutation_guard()?;
                matches!(
                    self.inline_version_state(object_id, base)?,
                    Some(InlineVersionState::Live(_))
                )
            };
            if !current {
                self.prepare_blob_if_missing(&identity.content_hash)?;
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "storage-conversion"))]
mod tests {
    use super::*;

    #[test]
    fn ordinary_current_open_rejects_old_or_malformed_inventory_headers_without_rewriting() {
        for old in [true, false] {
            let root = sinomo_testdir::TestDir::new("content-current-header-only");
            let store = LocalContentStore::new(&root).unwrap();
            let path = store.content_reservation_batch_sentinel_path();
            let mut sentinel = store.inline_sentinel_unlocked().unwrap().unwrap();
            if old {
                sentinel.format_version = 3;
            } else {
                sentinel.inventory = Some(ContentInventoryState::Pending {
                    identity: String::new(),
                });
            }
            let bytes = encode_content_reservation_batch_sentinel(&sentinel).unwrap();
            fs::write(&path, &bytes).unwrap();
            drop(store);
            assert!(LocalContentStore::new(&root).is_err());
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn pending_inventory_only_requests_preparation_for_missing_units() {
        let root = sinomo_testdir::TestDir::new("content-partial-inventory");
        let store = LocalContentStore::new(&root).unwrap();
        let manifest = store.put_object_version("object", "v1", b"local").unwrap();
        let missing = content_hash(b"not imported");
        assert!(content_error_is_not_found(
            &store.read_manifest("object", "v2").unwrap_err()
        ));
        assert!(content_error_is_not_found(
            &store.read_blob(&missing).unwrap_err()
        ));

        let mut sentinel = store.inline_sentinel_unlocked().unwrap().unwrap();
        sentinel.inventory = Some(ContentInventoryState::Pending {
            identity: "partial".into(),
        });
        fs::write(
            store.content_reservation_batch_sentinel_path(),
            encode_content_reservation_batch_sentinel(&sentinel).unwrap(),
        )
        .unwrap();

        assert_eq!(store.read_manifest("object", "v1").unwrap(), manifest);
        assert_eq!(
            store.read_blob_range(&manifest.content_hash, 1, 3).unwrap(),
            b"oca"
        );
        // Without a provider, pending units cannot be treated as absent.
        assert!(matches!(
            store.read_manifest("object", "v2"),
            Err(ContentStoreError::StoragePreparationPending { .. })
        ));
        assert!(matches!(
            store.read_blob(&missing),
            Err(ContentStoreError::StoragePreparationPending { .. })
        ));
    }
}

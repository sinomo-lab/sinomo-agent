//! Service-side object content access helpers.
//!
//! These helpers centralize how the networked service opens current object
//! bytes, validates content hashes and sizes, reads patch ranges, and derives
//! size hints from local manifests. They sit above the content store so write,
//! transfer, repair, and POSIX paths all use the same validation behavior.

use crate::metadata_pages::walk_metadata_pages;
use crate::transfer::PendingNetworkedWrite;
use crate::*;

/// The size of the content `content` durably holds for this object version:
/// its manifest when that names `expected_hash` and its bytes are readable,
/// or else a readable blob with that hash. A node's own write is a blob until
/// its version is published, and a blob is the same bytes whichever version
/// names them.
#[tracing::instrument(
    target = "sinomo.perf",
    level = "trace",
    name = "dfs.content.held_size",
    skip_all,
    fields(stage = "dfs.content.held_size")
)]
pub(crate) fn held_content_size(
    content: &LocalContentStore,
    object_id: &DfsObjectId,
    version: &DfsVersion,
    expected_hash: &str,
) -> Option<u64> {
    // A concurrent append pins its certified predecessor view. A miss
    // still needs normal lookup. A failed verification cannot certify W.
    if let Some(size) = content
        .held_inline_size_during_append(object_id.as_str(), version.as_str(), expected_hash)
        .ok()?
    {
        return Some(size);
    }
    if let Some(size_bytes) = content
        .read_manifest(object_id.as_str(), version.as_str())
        .ok()
        .filter(|manifest| {
            manifest.content_hash == expected_hash
                && content.manifest_content_available(manifest).unwrap_or(false)
        })
        .map(|manifest| manifest.size_bytes)
    {
        return Some(size_bytes);
    }
    content
        .open_blob_stream(expected_hash)
        .ok()
        .map(|reader| reader.size_bytes())
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    pub(crate) fn open_pending_write_blob_stream(
        &self,
        pending: &PendingNetworkedWrite,
    ) -> Result<ObjectVersionReader, DfsError> {
        if let Ok((manifest, reader)) = self
            .content
            .open_object_version_stream(pending.object_id.as_str(), pending.version.as_str())
            && manifest.content_hash == pending.content_hash
            && (pending.size_bytes == 0 || manifest.size_bytes == pending.size_bytes)
        {
            return Ok(reader);
        }
        // Concurrent serialized writers can transiently share an
        // object/version identity while retaining distinct immutable
        // blobs. The manifest names only the latest contender; fall back
        // to the pending intent's exact content hash below.

        let reader = self.content.open_blob_stream(&pending.content_hash)?;
        if pending.size_bytes != 0 && reader.size_bytes() != pending.size_bytes {
            return Err(DfsError::Distributed {
                message: format!(
                    "pending write blob size mismatch for {} {}: expected {}, actual {}",
                    pending.object_id,
                    pending.version,
                    pending.size_bytes,
                    reader.size_bytes()
                ),
            });
        }
        Ok(ObjectVersionReader::from_blob(reader))
    }

    pub(crate) fn open_content_hash_stream(
        &self,
        object_id: &DfsObjectId,
        version: &DfsVersion,
        content_hash: &str,
        expected_size_bytes: Option<u64>,
    ) -> Result<(u64, ObjectVersionReader), DfsError> {
        if let Ok((manifest, reader)) = self
            .content
            .open_object_version_stream(object_id.as_str(), version.as_str())
        {
            if manifest.content_hash != content_hash {
                return Err(DfsError::ContentHashMismatch {
                    expected: content_hash.to_string(),
                    actual: manifest.content_hash,
                });
            }
            if let Some(expected_size_bytes) = expected_size_bytes
                && manifest.size_bytes != expected_size_bytes
            {
                return Err(DfsError::Distributed {
                    message: format!(
                        "object version size mismatch for {object_id} {version}: expected {expected_size_bytes}, actual {}",
                        manifest.size_bytes
                    ),
                });
            }
            return Ok((manifest.size_bytes, reader));
        }

        let reader = self.content.open_blob_stream(content_hash)?;
        if let Some(expected_size_bytes) = expected_size_bytes
            && reader.size_bytes() != expected_size_bytes
        {
            return Err(DfsError::Distributed {
                message: format!(
                    "content blob size mismatch for {object_id} {version}: expected {expected_size_bytes}, actual {}",
                    reader.size_bytes()
                ),
            });
        }
        let size_bytes = reader.size_bytes();
        Ok((size_bytes, ObjectVersionReader::from_blob(reader)))
    }

    /// Legacy SIFS exact-version API. Current authoritative metadata or an
    /// explicit retained record must authorize the requested content.
    pub fn read_object_version_content(
        &mut self,
        object_id: &DfsObjectId,
        version: &DfsVersion,
        content_hash: &str,
        expected_size_bytes: Option<u64>,
    ) -> Result<Vec<u8>, DfsError> {
        self.read_file_version_content(
            &DfsFileVersionIdentity {
                file_system_id: sifs_file_system_id(),
                object_id: object_id.clone(),
                version: version.clone(),
            },
            content_hash,
            expected_size_bytes,
        )
    }

    #[cfg(test)]
    pub(crate) fn open_content_hash_range_stream(
        &self,
        object_id: &DfsObjectId,
        version: &DfsVersion,
        content_hash: &str,
        expected_size_bytes: Option<u64>,
        offset: u64,
        max_bytes: usize,
    ) -> Result<ObjectVersionReader, DfsError> {
        if let Ok((manifest, reader)) = self.content.open_object_version_range_stream(
            object_id.as_str(),
            version.as_str(),
            offset,
            max_bytes,
        ) {
            if manifest.content_hash != content_hash {
                return Err(DfsError::ContentHashMismatch {
                    expected: content_hash.to_string(),
                    actual: manifest.content_hash,
                });
            }
            if let Some(expected_size_bytes) = expected_size_bytes
                && manifest.size_bytes != expected_size_bytes
            {
                return Err(DfsError::Distributed {
                    message: format!(
                        "object version range size mismatch for {object_id} {version}: expected {expected_size_bytes}, actual {}",
                        manifest.size_bytes
                    ),
                });
            }
            return Ok(reader);
        }

        let reader = self
            .content
            .open_blob_range_stream(content_hash, offset, max_bytes)?;
        if let Some(expected_size_bytes) = expected_size_bytes {
            let range_start = reader.offset();
            let range_end = range_start.saturating_add(reader.remaining_bytes());
            if range_start > expected_size_bytes || range_end > expected_size_bytes {
                return Err(DfsError::Distributed {
                    message: format!(
                        "content blob range for {object_id} {version} exceeds expected size {expected_size_bytes}: {range_start}..{range_end}"
                    ),
                });
            }
        }
        Ok(ObjectVersionReader::from_blob_range(reader))
    }

    pub(crate) fn open_patch_blob_stream(
        &self,
        patch_hash: &str,
        size_bytes: u64,
    ) -> Result<ObjectVersionReader, DfsError> {
        let max_bytes = usize::try_from(size_bytes).map_err(|_| DfsError::Distributed {
            message: format!("DFS patch cannot be addressed on this platform: {size_bytes} bytes"),
        })?;
        let reader = self
            .content
            .open_blob_range_stream(patch_hash, 0, max_bytes)
            .map_err(|source| DfsError::ContentStore {
                message: format!("failed to open DFS patch blob {patch_hash}: {source}"),
            })?;
        if reader.remaining_bytes() != size_bytes {
            return Err(DfsError::Distributed {
                message: format!(
                    "DFS patch size mismatch for {patch_hash}: expected {size_bytes}, actual {}",
                    reader.remaining_bytes()
                ),
            });
        }
        Ok(ObjectVersionReader::from_blob_range(reader))
    }

    pub(crate) fn object_content_size_hint(
        &self,
        object: &DfsObjectMetadata,
    ) -> Result<Option<u64>, DfsError> {
        if !matches!(object.kind, DfsObjectKind::File | DfsObjectKind::Symlink) {
            return Ok(None);
        }
        if let Ok(manifest) = self
            .content
            .read_manifest(object.object_id.as_str(), object.version.as_str())
        {
            return Ok(Some(manifest.size_bytes));
        }
        if object.content_size_bytes.is_some() {
            return Ok(object.content_size_bytes);
        }
        if let Some(backend) = self.metadata_backend.as_ref()
            && let Some(version) = backend.get_version(&object.object_id, &object.version)?
            && version.size_bytes.is_some()
        {
            return Ok(version.size_bytes);
        }
        if let Some(expected_hash) = object.content_hash.as_ref()
            && let Some(manifest) = self
                .content
                .manifests_for_object(object.object_id.as_str())?
                .into_iter()
                .rev()
                .find(|manifest| &manifest.content_hash == expected_hash)
        {
            return Ok(Some(manifest.size_bytes));
        }
        if let Some(backend) = self.metadata_backend.as_ref()
            && let Some(expected_hash) = object.content_hash.as_ref()
        {
            let mut matching_size_bytes = None;
            walk_metadata_pages(|cursor| {
                let page = backend.versions_for_object_page(
                    &object.object_id,
                    cursor,
                    DFS_METADATA_OBJECT_VERSION_PAGE_SIZE,
                )?;
                for version in page.versions {
                    if version.content_hash.as_ref() == Some(expected_hash) {
                        matching_size_bytes = Some(version.size_bytes);
                    }
                }
                Ok(page.next_cursor)
            })?;
            if let Some(size_bytes) = matching_size_bytes {
                return Ok(size_bytes);
            }
        }
        Ok(None)
    }

    pub(crate) fn local_object_version_manifest_size_if_matches(
        &self,
        object_id: &DfsObjectId,
        version: &DfsVersion,
        expected_hash: &str,
    ) -> Option<u64> {
        held_content_size(&self.content, object_id, version, expected_hash)
    }

    /// Repair may reuse a content-addressed blob, but its durability receipt
    /// must also survive an exact-version CommitVersion replay after restart.
    /// Bind missing manifests before publishing that receipt; never overwrite
    /// a conflicting or unreadable version manifest.
    pub(crate) fn ensure_local_repair_manifest(
        &self,
        object_id: &DfsObjectId,
        version: &DfsVersion,
        content_hash: &str,
    ) -> Result<bool, DfsError> {
        match self
            .content
            .read_manifest(object_id.as_str(), version.as_str())
        {
            Ok(manifest) => {
                return Ok(manifest.object_id == object_id.as_str()
                    && manifest.version == version.as_str()
                    && manifest.content_hash == content_hash
                    && self.content.manifest_content_available(&manifest)?);
            }
            Err(ContentStoreError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let reader = match self.content.open_blob_stream(content_hash) {
            Ok(reader) => reader,
            Err(ContentStoreError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        let size = reader.size_bytes();
        if self
            .pending_write_size_hint(object_id, version, content_hash)?
            .is_some_and(|expected| expected != size)
        {
            return Ok(false);
        }
        self.content.put_blob_only_manifest(
            object_id.as_str(),
            version.as_str(),
            content_hash,
            size,
        )?;
        Ok(true)
    }
}

pub(crate) fn object_content_identity(
    object: &DfsObjectMetadata,
) -> Option<ContentVersionIdentity> {
    Some(ContentVersionIdentity {
        content_hash: object.content_hash.clone()?,
        size_bytes: object.content_size_bytes?,
    })
}

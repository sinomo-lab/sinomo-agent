use super::*;

/// Verify the complete bounded payload, including bytes outside a requested
/// range. Return the bytes we hashed so a reader never re-reads the segment.
pub(in crate::content_store) fn read_verified_inline_payload(
    path: &Path,
    payload_offset: u64,
    size_bytes: u64,
    content_hash: &str,
) -> Result<Vec<u8>> {
    if size_bytes > INLINE_BLOB_SMALL_LIMIT_BYTES {
        return Err(inline_error(
            "inline payload exceeds its bounded representation",
        ));
    }
    let mut file = fs::File::open(path).map_err(|source| ContentStoreError::Io {
        path: path.to_owned(),
        source,
    })?;
    let metadata = file.metadata().map_err(|source| ContentStoreError::Io {
        path: path.to_owned(),
        source,
    })?;
    if !metadata.is_file()
        || payload_offset
            .checked_add(size_bytes)
            .is_none_or(|end| end > metadata.len())
    {
        return Err(inline_error(
            "inline payload locator exceeds its retained segment",
        ));
    }
    let mut bytes = vec![0; size_bytes as usize];
    file.seek(SeekFrom::Start(payload_offset))
        .and_then(|_| {
            BlobReader::with_remaining(file, size_bytes, size_bytes).read_exact(&mut bytes)
        })
        .map_err(|source| ContentStoreError::Io {
            path: path.to_owned(),
            source,
        })?;
    ensure_bytes_match_hash(content_hash, &bytes)?;
    Ok(bytes)
}

impl LocalContentStore {
    pub(in crate::content_store) fn inline_sentinel_unlocked(
        &self,
    ) -> Result<Option<ContentStoreReservationBatchSentinel>> {
        let path = self.content_reservation_batch_sentinel_path();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(source)
                if source.kind() == io::ErrorKind::NotFound
                    && !self.content_reservation_writer_initialized =>
            {
                if self.root.exists()
                    && fs::read_dir(&self.root)
                        .map_err(|source| ContentStoreError::Io {
                            path: self.root.clone(),
                            source,
                        })?
                        .next()
                        .is_some()
                {
                    return Err(ContentStoreError::UnsupportedStorageFormat {
                        root: self.root.clone(),
                    });
                }
                return Ok(None);
            }
            Err(source) => return Err(ContentStoreError::Io { path, source }),
        };
        let sentinel = decode_content_reservation_batch_sentinel(&bytes)?;
        self.validate_owner_sentinel(&sentinel)?;
        Ok(
            (sentinel.content_binding_layout == self.inline_store.expected_layout())
                .then_some(sentinel),
        )
    }

    pub(in crate::content_store) fn inline_binding_view(
        &self,
    ) -> Result<Option<InlineBindingView>> {
        self.inline_binding_view_with_validation(false)
    }

    pub(in crate::content_store) fn inline_binding_view_verified(
        &self,
    ) -> Result<Option<InlineBindingView>> {
        self.inline_binding_view_with_validation(true)
    }

    fn inline_binding_view_with_validation(
        &self,
        force: bool,
    ) -> Result<Option<InlineBindingView>> {
        let _owner = self.content_mutation_guard()?;
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(None);
        };
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        refresh_resident(
            &self.inline_store.owner.root,
            &sentinel.store_incarnation,
            &mut state,
            force,
        )?;
        Ok(Some(state.view.clone()))
    }

    pub(in crate::content_store) fn inline_manifest_for_content(
        &self,
        object_id: &str,
        hash: &str,
        size: u64,
    ) -> Result<Option<ContentManifest>> {
        let _owner = self.content_mutation_guard()?;
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(None);
        };
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        refresh_resident(
            &self.inline_store.owner.root,
            &sentinel.store_incarnation,
            &mut state,
            false,
        )?;
        let manifest = state
            .view
            .content_versions
            .get(&(object_id.into(), hash.into(), size))
            .and_then(|versions| versions.last())
            .and_then(|version| state.view.live_manifest(object_id, version))
            .cloned();
        Ok(manifest)
    }

    pub(in crate::content_store) fn inline_version_state(
        &self,
        object_id: &str,
        version: &str,
    ) -> Result<Option<InlineVersionState>> {
        let _owner = self.content_mutation_guard()?;
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(None);
        };
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        refresh_resident(
            &self.inline_store.owner.root,
            &sentinel.store_incarnation,
            &mut state,
            false,
        )?;
        Ok(state
            .view
            .versions
            .get(&(object_id.to_owned(), version.to_owned()))
            .cloned())
    }

    pub(in crate::content_store) fn inline_blob_entry(
        &self,
        hash: &str,
    ) -> Result<Option<InlineBlobEntry>> {
        let owner = self.content_mutation_guard()?;
        Ok(match self.lookup_inline_blob(hash, &owner)? {
            InlineBlobLookup::Live(entry) => Some(entry),
            InlineBlobLookup::Deleted | InlineBlobLookup::Untracked => None,
        })
    }

    pub(in crate::content_store) fn lookup_inline_blob(
        &self,
        hash: &str,
        _owner: &ContentMutationGuard,
    ) -> Result<InlineBlobLookup> {
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(InlineBlobLookup::Untracked);
        };
        hash_hex(hash)?;
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        refresh_resident(
            &self.inline_store.owner.root,
            &sentinel.store_incarnation,
            &mut state,
            false,
        )?;
        Ok(if state.view.deleted_blobs.contains(hash) {
            InlineBlobLookup::Deleted
        } else if let Some(entry) = state.view.blobs.get(hash) {
            InlineBlobLookup::Live(entry.clone())
        } else {
            InlineBlobLookup::Untracked
        })
    }

    pub(in crate::content_store) fn inline_remove_blob_unlocked(&self, hash: &str) -> Result<bool> {
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(false);
        };
        let _reservation = self.lock_content_reservations_for_write()?;
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        ensure_writer(
            &self.inline_store.owner.root,
            &sentinel.store_incarnation,
            &mut state,
        )?;
        if !state.view.blobs.contains_key(hash) {
            return Ok(false);
        }
        append_operation(
            &self.inline_store.owner.root,
            &sentinel,
            &mut state,
            InlineOperation::RemoveBlob {
                content_hash: hash.to_owned(),
            },
            &[],
        )?;
        Ok(true)
    }

    /// Re-adopt a hash that the authoritative overlay previously retired.
    /// This record intentionally has no version manifest: blob-only APIs keep
    /// their public contract while a stale stored copy cannot clear a tombstone.
    pub(in crate::content_store) fn try_restore_inline_blob(
        &self,
        hash: &str,
        bytes: &[u8],
    ) -> Result<bool> {
        let owner = self.content_mutation_guard()?;
        if bytes.len() as u64 > INLINE_BLOB_SMALL_LIMIT_BYTES {
            return Ok(false);
        }
        ensure_bytes_match_hash(hash, bytes)?;
        if self.verified_inline_blob_exists(hash, &owner)? {
            return Ok(true);
        }
        self.ensure_quota_delta(ContentStoreQuotaDelta {
            blob_bytes: bytes.len() as u64,
            ..ContentStoreQuotaDelta::default()
        })?;
        let reservation = self.lock_content_reservations_for_write()?;
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        append_operation(
            &self.inline_store.owner.root,
            &reservation.sentinel,
            &mut state,
            InlineOperation::Blob {
                content_hash: hash.to_owned(),
                size_bytes: bytes.len() as u64,
                published_at_unix_nanos: system_time_nanos_since_epoch_saturating(SystemTime::now()),
            },
            bytes,
        )?;
        drop(state);
        self.apply_stats_delta(ContentStoreStatsDelta {
            blob_count: 1,
            blob_bytes: bytes.len() as i128,
            ..ContentStoreStatsDelta::default()
        })?;
        Ok(true)
    }

    pub(in crate::content_store) fn inline_reservation_state(
        &self,
        identity: &ContentStoreReservationIdentity,
    ) -> Result<Option<InlineReservationState>> {
        let _owner = self.content_mutation_guard()?;
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(None);
        };
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        refresh_resident(
            &self.inline_store.owner.root,
            &sentinel.store_incarnation,
            &mut state,
            false,
        )?;
        Ok(state.view.reservations.get(identity).cloned())
    }

    pub(super) fn verified_inline_blob_exists(
        &self,
        hash: &str,
        owner: &ContentMutationGuard,
    ) -> Result<bool> {
        let InlineBlobLookup::Live(entry) = self.lookup_inline_blob(hash, owner)? else {
            return Ok(false);
        };
        self.open_inline_entry(hash, entry, owner)?;
        Ok(true)
    }

    pub(in crate::content_store) fn open_inline_blob(
        &self,
        hash: &str,
        owner: &ContentMutationGuard,
    ) -> Result<Option<(Vec<u8>, InlineReaderLease)>> {
        let entry = match self.lookup_inline_blob(hash, owner)? {
            InlineBlobLookup::Untracked => return Ok(None),
            InlineBlobLookup::Deleted => {
                return Err(ContentStoreError::Io {
                    path: self.blob_path(hash)?,
                    source: io::Error::new(
                        io::ErrorKind::NotFound,
                        "content hash was durably collected",
                    ),
                });
            }
            InlineBlobLookup::Live(entry) => entry,
        };
        self.open_inline_entry(hash, entry, owner).map(Some)
    }

    // A reuse check must also be able to acquire the reader's generation lease.
    pub(in crate::content_store) fn open_inline_entry(
        &self,
        hash: &str,
        entry: InlineBlobEntry,
        _owner: &ContentMutationGuard,
    ) -> Result<(Vec<u8>, InlineReaderLease)> {
        let lock_path =
            generation_root(&self.inline_store.owner.root, entry.generation).join("readers.lock");
        let generation_lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|source| ContentStoreError::Io {
                path: lock_path.clone(),
                source,
            })?;
        FileExt::lock_shared(&generation_lock).map_err(|source| ContentStoreError::Io {
            path: lock_path,
            source,
        })?;
        let bytes = entry.verified_payload(hash)?;
        Ok((
            bytes,
            InlineReaderLease {
                _store: self.inline_store.clone(),
                generation_lock,
            },
        ))
    }

    /// Check the tuple against live and retired versions. The caller can reuse
    /// the live entry while it holds the mutation guard for this operation.
    pub(in crate::content_store) fn checked_inline_version(
        &self,
        manifest: &ContentManifest,
    ) -> Result<Option<InlineVersionEntry>> {
        if let Some(prior) = self.inline_version_state(&manifest.object_id, &manifest.version)? {
            let existing_hash = version_hash(&prior);
            if existing_hash != manifest.content_hash {
                return Err(ContentStoreError::VersionHashConflict {
                    object_id: manifest.object_id.clone(),
                    version: manifest.version.clone(),
                    existing_hash: existing_hash.to_owned(),
                    new_hash: manifest.content_hash.clone(),
                });
            }
            if let InlineVersionState::Live(entry) = prior {
                if entry.manifest.size_bytes != manifest.size_bytes {
                    return Err(inline_error(
                        "same tuple/hash has a different declared size",
                    ));
                }
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    pub(in crate::content_store) fn try_write_inline_binding(
        &self,
        object_id: &str,
        version: &str,
        bytes: &[u8],
    ) -> Result<Option<ContentManifest>> {
        self.try_write_inline_binding_with_phase(object_id, version, bytes, false)
    }

    pub(in crate::content_store) fn try_write_inline_binding_with_phase(
        &self,
        object_id: &str,
        version: &str,
        bytes: &[u8],
        preserve_extents: bool,
    ) -> Result<Option<ContentManifest>> {
        if bytes.len() as u64 > INLINE_BLOB_SMALL_LIMIT_BYTES {
            return Ok(None);
        }
        let manifest = ContentManifest {
            object_id: object_id.to_owned(),
            version: version.to_owned(),
            content_hash: content_hash(bytes),
            size_bytes: bytes.len() as u64,
            extents: Vec::new(),
        };
        let encoded_manifest_bytes = encode_manifest(&manifest)?.len() as u64;
        let owner = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.root_wait", stage = "dfs.inline.root_wait")
            .in_scope(|| self.content_mutation_guard())?;
        let _root = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.root_held", stage = "dfs.inline.root_held").entered();
        let Some(_) = self.inline_sentinel_unlocked()? else {
            return Ok(None);
        };
        let reservation_guard = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.reservation_wait", stage = "dfs.inline.reservation_wait")
            .in_scope(|| self.lock_content_reservations_for_write())?;
        let existing = self.checked_inline_version(&manifest)?;
        if preserve_extents
            && existing
                .as_ref()
                .is_some_and(|entry| !entry.manifest.extents.is_empty())
        {
            return Ok(None);
        }
        let published_at = existing.as_ref().map_or_else(
            || system_time_nanos_since_epoch_saturating(SystemTime::now()),
            |entry| entry.published_at_unix_nanos,
        );
        // Quota admission rebuilds a coherent union under the mutation owner.
        // A durable append followed by a stats error is rebuilt, never counted
        // twice by replaying an old delta on a newly reconstructed snapshot.
        self.quota_stats_initialized.store(false, Ordering::Release);
        let existing_blob_bytes = self
            .readable_blob_size(&manifest.content_hash)?
            .unwrap_or(0);
        self.ensure_quota_delta(ContentStoreQuotaDelta {
            blob_bytes: manifest.size_bytes.saturating_sub(existing_blob_bytes),
            logical_object_bytes: if existing.is_some() {
                0
            } else {
                manifest.size_bytes
            },
            manifest_bytes: if existing.is_some() {
                0
            } else {
                encoded_manifest_bytes
            },
            ..ContentStoreQuotaDelta::default()
        })?;
        self.clear_orphan_observations_before_manifest_publish(std::iter::once(&manifest))?;
        let identity = ContentStoreReservationIdentity {
            object_id: object_id.to_owned(),
            version: version.to_owned(),
            content_hash: manifest.content_hash.clone(),
        };
        // Generic staging/retry is a renewal even for an identical tuple. Clear
        // its old absence epoch and keep grace monotonic across clock rollback.
        self.remove_manifest_absence_observation(&identity)?;
        let previous_reservation_time =
            self.inline_reservation_state(&identity)?
                .and_then(|state| match state {
                    InlineReservationState::Live(record) => Some(record.reserved_at_unix_nanos),
                    InlineReservationState::Released => None,
                });
        let reservation = if manifest.content_hash == intrinsic_empty_content_hash() {
            None
        } else {
            Some(ContentStoreReservationRecord {
                identity,
                reserved_at_unix_nanos: refreshed_reservation_timestamp(previous_reservation_time),
                causal_stamp: reservation_guard.sentinel.stamp(),
            })
        };
        let reuse_payload = self.verified_inline_blob_exists(&manifest.content_hash, &owner)?;
        let operation = if reuse_payload {
            InlineOperation::Link {
                manifest: manifest.clone(),
                published_at_unix_nanos: published_at,
                reservation,
            }
        } else {
            InlineOperation::Bind {
                manifest: manifest.clone(),
                published_at_unix_nanos: published_at,
                reservation,
            }
        };
        {
            let mut state = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.state_wait", stage = "dfs.inline.state_wait")
                .in_scope(|| self.inline_store.owner.state.lock())
                .map_err(|_| inline_error("resident binding mutex poisoned"))?;
            let _append = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.append", stage = "dfs.inline.append").entered();
            append_operation(
                &self.inline_store.owner.root,
                &reservation_guard.sentinel,
                &mut state,
                operation,
                if reuse_payload {
                    &[]
                } else {
                    bytes
                },
            )?;
        }
        self.quota_stats_initialized.store(false, Ordering::Release);
        if self.quota.is_some() {
            self.replace_stats_snapshot(&self.scan_stats()?)?;
        }
        self.evict_stream_manifest(&self.manifest_path(object_id, version));
        Ok(Some(manifest))
    }

    /// Caller holds the mutation owner and reservation write flock.
    pub(in crate::content_store) fn inline_reserve_owned_identity_unlocked(
        &self,
        record: &ContentStoreReservationRecord,
        sentinel: &ContentStoreReservationBatchSentinel,
    ) -> Result<bool> {
        self.validate_owner_sentinel(sentinel)?;
        if sentinel.content_binding_layout != self.inline_store.expected_layout() {
            return Ok(false);
        }
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        ensure_writer(
            &self.inline_store.owner.root,
            &sentinel.store_incarnation,
            &mut state,
        )?;
        let mut renewed = record.clone();
        if let Some(InlineReservationState::Live(previous)) =
            state.view.reservations.get(&record.identity)
        {
            renewed.reserved_at_unix_nanos = refreshed_reservation_timestamp(Some(
                previous
                    .reserved_at_unix_nanos
                    .max(record.reserved_at_unix_nanos),
            ));
        }
        append_operation(
            &self.inline_store.owner.root,
            sentinel,
            &mut state,
            InlineOperation::Reserve(renewed),
            &[],
        )?;
        Ok(true)
    }

    /// Caller proved catalog coverage/absence under both ownership locks.
    pub(in crate::content_store) fn inline_release_reservations_unlocked(
        &self,
        identities: &BTreeSet<ContentStoreReservationIdentity>,
    ) -> Result<()> {
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(());
        };
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        for identity in identities {
            append_operation(
                &self.inline_store.owner.root,
                &sentinel,
                &mut state,
                InlineOperation::Release(identity.clone()),
                &[],
            )?;
        }
        Ok(())
    }

    pub(in crate::content_store) fn inline_delete_version_unlocked(
        &self,
        object_id: &str,
        version: &str,
        hash: &str,
    ) -> Result<bool> {
        let Some(sentinel) = self.inline_sentinel_unlocked()? else {
            return Ok(false);
        };
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        append_operation(
            &self.inline_store.owner.root,
            &sentinel,
            &mut state,
            InlineOperation::DeleteVersion {
                object_id: object_id.to_owned(),
                version: version.to_owned(),
                content_hash: hash.to_owned(),
            },
            &[],
        )?;
        drop(state);
        self.evict_stream_manifest(&self.manifest_path(object_id, version));
        Ok(true)
    }

    pub(in crate::content_store) fn inline_manifest_published(
        &self,
        manifest: &ContentManifest,
    ) -> Result<()> {
        let _owner = self.content_mutation_guard()?;
        let reservation = self.lock_content_reservations_for_write()?;
        let identity = ContentStoreReservationIdentity {
            object_id: manifest.object_id.clone(),
            version: manifest.version.clone(),
            content_hash: manifest.content_hash.clone(),
        };
        let record = if manifest.content_hash == intrinsic_empty_content_hash() {
            None
        } else {
            Some(ContentStoreReservationRecord {
                identity: identity.clone(),
                reserved_at_unix_nanos: refreshed_reservation_timestamp(
                    self.inline_reservation_state(&identity)?
                        .and_then(|state| match state {
                            InlineReservationState::Live(record) => {
                                Some(record.reserved_at_unix_nanos)
                            }
                            InlineReservationState::Released => None,
                        }),
                ),
                causal_stamp: reservation.sentinel.stamp(),
            })
        };
        let mut state = self
            .inline_store
            .owner
            .state
            .lock()
            .map_err(|_| inline_error("resident binding mutex poisoned"))?;
        append_operation(
            &self.inline_store.owner.root,
            &reservation.sentinel,
            &mut state,
            InlineOperation::ExternalBinding {
                manifest: manifest.clone(),
                published_at_unix_nanos: system_time_nanos_since_epoch_saturating(SystemTime::now()),
                reservation: record,
            },
            &[],
        )?;
        drop(state);
        self.evict_stream_manifest(&self.manifest_path(&manifest.object_id, &manifest.version));
        Ok(())
    }
}

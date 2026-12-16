//! One physical log per inline catalog. A writer drains only requests already
//! present, with no batching timer. No guard crosses a thread boundary.
use super::*;
use std::borrow::Cow;
use std::sync::{TryLockError, mpsc};

const MAX_READY: usize = 8; // At most 128 KiB of queued inline payloads.

#[derive(Debug, Default)]
pub(super) struct BindingQueue {
    turn: Mutex<()>,
    ready: Mutex<Vec<QueuedBinding>>,
}

#[derive(Debug)]
struct QueuedBinding {
    binding: Binding<'static>,
    answer: mpsc::SyncSender<Result<Option<ContentManifest>>>,
}

#[derive(Debug)]
struct Binding<'a> {
    store: Cow<'a, LocalContentStore>,
    manifest: ContentManifest,
    manifest_bytes: u64,
    bytes: Cow<'a, [u8]>,
    preserve_extents: bool,
}

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_SYNC: RefCell<Option<Box<dyn FnOnce(usize)>>> = const {RefCell::new(None)};
    pub(super) static QUEUED: RefCell<Option<Box<dyn FnOnce()>>> = const {RefCell::new(None)};
}

impl LocalContentStore {
    pub(super) fn submit_binding(
        &self,
        manifest: ContentManifest,
        bytes: &[u8],
        preserve_extents: bool,
    ) -> Result<Option<ContentManifest>> {
        validate_key(&manifest.object_id, &manifest.version)?;
        let manifest_bytes = encode_manifest(&manifest)?.len() as u64;
        let binding = Binding {
            store: Cow::Borrowed(self),
            manifest,
            manifest_bytes,
            bytes: Cow::Borrowed(bytes),
            preserve_extents,
        };
        let queue = &self.inline_store.owner.bindings;
        // Never queue behind another thread while already holding the
        // content owner. Quota charges are admitted one at a time against
        // the latest durable union, including changes by other processes.
        if self.quota.is_some()
            || !self.content_reservation_writer_initialized
            || self.inline_store.identity_error.is_some()
            || ContentMutationGuard::already_held(self.inline_store.root())
        {
            return binding.single();
        }
        let held = || {
            tracing::trace_span!(target: "sinomo.perf", "dfs.inline.stream_held", stage = "dfs.inline.stream_held").entered()
        };
        let acquire = || {
            tracing::trace_span!(target: "sinomo.perf", "dfs.inline.stream_wait", stage = "dfs.inline.stream_wait")
            .in_scope(|| queue.turn.lock()).map_err(|_| inline_error("binding writer poisoned"))
        };
        match queue.turn.try_lock() {
            Ok(_turn) => {
                let _held = held();
                return binding.single();
            }
            Err(TryLockError::Poisoned(_)) => return Err(inline_error("binding writer poisoned")),
            Err(TryLockError::WouldBlock) => {}
        }
        let (answer, response) = mpsc::sync_channel(1);
        {
            let mut ready = queue
                .ready
                .lock()
                .map_err(|_| inline_error("binding queue poisoned"))?;
            if ready.len() == MAX_READY {
                drop(ready);
                let _turn = acquire()?;
                let _held = held();
                return binding.single();
            }
            ready.push(QueuedBinding {
                binding: Binding {
                    store: Cow::Owned(self.clone()),
                    manifest: binding.manifest,
                    manifest_bytes,
                    bytes: Cow::Owned(bytes.to_vec()),
                    preserve_extents,
                },
                answer,
            });
        }
        #[cfg(test)]
        QUEUED.with(|slot| {
            if let Some(notify) = slot.borrow_mut().take() {
                notify();
            }
        });
        let _turn = acquire()?;
        let _held = held();
        if let Ok(answer) = response.try_recv() {
            return answer;
        }
        let ready = std::mem::take(
            &mut *queue
                .ready
                .lock()
                .map_err(|_| inline_error("binding queue poisoned"))?,
        );
        // The group has distinct keys and payload hashes. A second use of
        // either must see the preceding result (including deduplication).
        let mut remaining = ready.as_slice();
        while let Some(first) = remaining.first() {
            let mut count = 1;
            for next in &remaining[1..] {
                let m = &next.binding.manifest;
                if next.binding.store.root != first.binding.store.root
                    || remaining[..count].iter().any(|old| {
                        let prior = &old.binding.manifest;
                        prior.content_hash == m.content_hash
                            || prior.object_id == m.object_id && prior.version == m.version
                    })
                {
                    break;
                }
                count += 1;
            }
            let (group, rest) = remaining.split_at(count);
            let inputs = group.iter().map(|q| &q.binding).collect::<Vec<_>>();
            let results = write_bindings(&inputs);
            for (request, result) in group.iter().zip(results) {
                let _ = request.answer.send(result);
            }
            remaining = rest;
        }
        response
            .try_recv()
            .map_err(|_| inline_error("lost binding result"))?
    }

    /// Import discovery can share a root with the log writer. No other
    /// operation may treat this shared lease as a content mutation permit.
    pub(in crate::content_store) fn inline_lifecycle_read(&self) -> Result<Option<fs::File>> {
        if !self.content_reservation_writer_initialized
            || self.inline_store.identity_error.is_some()
            || ContentMutationGuard::already_held(self.inline_store.root())
        {
            return Ok(None);
        }
        let path = self.inline_store.root().join(INLINE_OWNER_LOCK);
        let file = fs::File::open(&path).map_err(|source| ContentStoreError::Io {
            path: path.clone(),
            source,
        })?;
        FileExt::lock_shared(&file).map_err(|source| ContentStoreError::Io { path, source })?;
        Ok(Some(file))
    }

    /// Only answer positively from the durable view preceding a concurrent
    /// append. A miss says nothing about the pending frames or an import.
    pub(crate) fn held_inline_size_during_append(
        &self,
        object: &str,
        version: &str,
        hash: &str,
    ) -> Result<Option<u64>> {
        if !self.inline_store.owner.appending.load(Ordering::Acquire) {
            return Ok(None);
        }
        self.prepare_version_if_missing(object, version)?;
        Ok(self
            .open_during_inline_append(hash, Some((object, version)))?
            .map(|reader| reader.size_bytes()))
    }

    pub(in crate::content_store) fn read_during_inline_append(
        &self,
        hash: &str,
    ) -> Result<Option<BlobReader>> {
        self.open_during_inline_append(hash, None)
    }

    fn open_during_inline_append(
        &self,
        hash: &str,
        binding: Option<(&str, &str)>,
    ) -> Result<Option<BlobReader>> {
        let owner = &self.inline_store.owner;
        if !owner.appending.load(Ordering::Acquire) {
            return Ok(None);
        }
        let Some(_lease) = self.inline_lifecycle_read()? else {
            return Ok(None);
        };
        let entry = {
            let state = owner
                .state
                .lock()
                .map_err(|_| inline_error("resident binding mutex poisoned"))?;
            if !owner.appending.load(Ordering::Acquire) {
                return Ok(None);
            }
            let Some(entry) = state.view.blobs.get(hash) else {
                return Ok(None);
            };
            if let Some((object, version)) = binding
                && (state.view.deleted_blobs.contains(hash)
                    || state
                        .view
                        .live_manifest(object, version)
                        .is_none_or(|manifest| {
                            manifest.content_hash != hash
                                || manifest.size_bytes != entry.size_bytes
                                || !manifest.extents.is_empty()
                        }))
            {
                return Ok(None);
            }
            entry.clone()
        };
        let (bytes, generation) = self.pin_verified_entry(hash, entry)?;
        #[cfg(test)]
        self.blob_stream_open_count.fetch_add(1, Ordering::Relaxed);
        Ok(Some(
            BlobReader::inline(bytes, 0, usize::MAX).retain_inline_generation(generation),
        ))
    }
}

impl Binding<'_> {
    fn single(&self) -> Result<Option<ContentManifest>> {
        write_bindings(&[self]).pop().expect("one binding result")
    }

    fn plan(
        &self,
        owner: &ContentMutationGuard,
        sentinel: &ContentStoreReservationBatchSentinel,
    ) -> Result<Option<AppendInput<'_>>> {
        let manifest = &self.manifest;
        let store = &self.store;
        let existing = store.checked_inline_version(manifest)?;
        if self.preserve_extents
            && existing
                .as_ref()
                .is_some_and(|e| !e.manifest.extents.is_empty())
        {
            return Ok(None);
        }
        let published_at = existing.as_ref().map_or_else(
            || system_time_nanos_since_epoch_saturating(SystemTime::now()),
            |entry| entry.published_at_unix_nanos,
        );
        store
            .quota_stats_initialized
            .store(false, Ordering::Release);
        if store.quota.is_some() {
            let blob = store
                .readable_blob_size(&manifest.content_hash)?
                .unwrap_or(0);
            store.ensure_quota_delta(ContentStoreQuotaDelta {
                blob_bytes: manifest.size_bytes.saturating_sub(blob),
                logical_object_bytes: if existing.is_some() {
                    0
                } else {
                    manifest.size_bytes
                },
                manifest_bytes: if existing.is_some() {
                    0
                } else {
                    self.manifest_bytes
                },
                ..Default::default()
            })?;
        }
        store.clear_orphan_observations_before_manifest_publish(std::iter::once(manifest))?;
        let identity = ContentStoreReservationIdentity {
            object_id: manifest.object_id.clone(),
            version: manifest.version.clone(),
            content_hash: manifest.content_hash.clone(),
        };
        store.remove_manifest_absence_observation(&identity)?;
        let previous = store
            .inline_reservation_state(&identity)?
            .and_then(|state| match state {
                InlineReservationState::Live(record) => Some(record.reserved_at_unix_nanos),
                InlineReservationState::Released => None,
            });
        let reservation = (manifest.content_hash != intrinsic_empty_content_hash()).then(|| {
            ContentStoreReservationRecord {
                identity,
                reserved_at_unix_nanos: refreshed_reservation_timestamp(previous),
                causal_stamp: sentinel.stamp(),
            }
        });
        Ok(Some(
            if store.verified_inline_blob_exists(&manifest.content_hash, owner)? {
                AppendInput {
                    operation: InlineOperation::Link {
                        manifest: manifest.clone(),
                        published_at_unix_nanos: published_at,
                        reservation,
                    },
                    payload: &[],
                    hash: intrinsic_empty_content_hash(),
                }
            } else {
                AppendInput {
                    operation: InlineOperation::Bind {
                        manifest: manifest.clone(),
                        published_at_unix_nanos: published_at,
                        reservation,
                    },
                    payload: &self.bytes,
                    hash: &manifest.content_hash,
                }
            },
        ))
    }
}

fn write_bindings(bindings: &[&Binding<'_>]) -> Vec<Result<Option<ContentManifest>>> {
    let mut results = (0..bindings.len()).map(|_| Ok(None)).collect::<Vec<_>>();
    if let Err(error) = persist(bindings, &mut results) {
        let message = error.to_string();
        let mut original = Some(error);
        for result in &mut results {
            if result.is_ok() {
                *result = Err(original.take().unwrap_or_else(|| inline_error(&message)));
            }
        }
    }
    results
}

fn persist(
    bindings: &[&Binding<'_>],
    results: &mut [Result<Option<ContentManifest>>],
) -> Result<()> {
    let store = &bindings[0].store;
    let stream = &store.inline_store.owner;
    let owner = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.root_wait", stage = "dfs.inline.root_wait")
        .in_scope(|| store.content_guard(true))?;
    let _root = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.root_held", stage = "dfs.inline.root_held").entered();
    if store.inline_sentinel_unlocked()?.is_none() {
        return Ok(());
    }
    if !store.content_reservation_writer_initialized {
        return Err(inline_error(
            "content reservation writes require LocalContentStore::new",
        ));
    }
    // The lifecycle owner excludes collection, quota maintenance and
    // reservation release. Keep the scan cut stable without taking the
    // reservation writer across the stream's sync.
    let _reservation = tracing::trace_span!(target:"sinomo.perf", "dfs.inline.reservation_wait", stage="dfs.inline.reservation_wait")
        .in_scope(|| store.lock_content_reservations_for_read_if_present())?
        .ok_or_else(|| inline_error("missing reservation lock"))?;
    let _reservation_held = tracing::trace_span!(target: "sinomo.perf", "dfs.inline.reservation_held", stage = "dfs.inline.reservation_held").entered();
    let Some(sentinel) = store.inline_sentinel_unlocked()? else {
        return Ok(());
    };
    let mut inputs = Vec::with_capacity(bindings.len());
    for (binding, result) in bindings.iter().zip(&mut *results) {
        match binding.plan(&owner, &sentinel) {
            Ok(Some(input)) => {
                inputs.push(input);
                *result = Ok(Some(binding.manifest.clone()));
            }
            other => *result = other.map(|_| None),
        }
    }
    if inputs.is_empty() {
        return Ok(());
    }
    let acquire_state = || {
        tracing::trace_span!(target: "sinomo.perf", "dfs.inline.state_wait", stage = "dfs.inline.state_wait")
        .in_scope(|| stream.state.lock()).map_err(|_| inline_error("resident binding mutex poisoned"))
    };
    let state_held = || {
        tracing::trace_span!(target: "sinomo.perf", "dfs.inline.state_held", stage = "dfs.inline.state_held").entered()
    };
    let mut append = {
        let mut state = acquire_state()?;
        let _held = state_held();
        let append = InlineAppend::prepare(&stream.root, &sentinel, &mut state, inputs)?;
        stream.appending.store(true, Ordering::Release);
        append
    };
    // On error, the next writer must recover and re-sync the actual tail.
    struct InFlight<'a>(&'a AtomicBool);
    impl Drop for InFlight<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let in_flight = InFlight(&stream.appending);
    #[cfg(test)]
    BEFORE_SYNC.with(|slot| {
        if let Some(pause) = slot.borrow_mut().take() {
            pause(append.frames.len());
        }
    });
    let tokens = append.sync()?;
    {
        let mut state = acquire_state()?;
        let _held = state_held();
        append.finish(&stream.root, &mut state, tokens)?;
        drop(in_flight);
    }
    for (binding, result) in bindings.iter().zip(results) {
        if let Ok(Some(manifest)) = result {
            let store = &binding.store;
            store
                .quota_stats_initialized
                .store(false, Ordering::Release);
            if store.quota.is_some() {
                store.replace_stats_snapshot(&store.scan_stats()?)?;
            }
            store.evict_stream_manifest(
                &store.manifest_path(&manifest.object_id, &manifest.version),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_group_recovers_only_complete_bindings_before_retry() {
        for complete in 0..=2 {
            let (_root, _owner, store) = super::super::tests::active_store("dfs-binding-prefix");
            let root = store.root.clone();
            let path = segment_path(&root, 1, 0);
            let writes = [("a", &b"first"[..]), ("b", &b"second"[..])];
            {
                let entries = writes.map(|(id, bytes)| {
                    let manifest = ContentManifest {
                        object_id: id.to_string(),
                        version: "v1".to_string(),
                        content_hash: content_hash(bytes),
                        size_bytes: bytes.len() as u64,
                        extents: Vec::new(),
                    };
                    Binding {
                        store: Cow::Borrowed(&store),
                        manifest_bytes: encode_manifest(&manifest).unwrap().len() as u64,
                        manifest,
                        bytes: Cow::Borrowed(bytes),
                        preserve_extents: false,
                    }
                });
                INLINE_FAULT.with(|fault| {
                    *fault.borrow_mut() = Some((root.clone(), InlineFault::LostAppendCompletion));
                });
                for answer in write_bindings(&[&entries[0], &entries[1]]) {
                    assert!(
                        answer
                            .unwrap_err()
                            .to_string()
                            .contains("lost append completion")
                    );
                }
            }
            drop(store);
            // No operation was acknowledged. Keep the real R0 frames through
            // this boundary, followed by a torn header if a frame was lost.
            if complete < 2 {
                let mut file = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                let mut length = 0;
                if complete == 1 {
                    let FrameRead::Complete(frame) =
                        read_frame(&mut file, &path, frame_limits()).unwrap()
                    else {
                        panic!("no first frame")
                    };
                    length = frame.frame_end();
                }
                file.set_len(length + 3).unwrap();
                file.sync_all().unwrap();
            }
            let store = LocalContentStore::new(&root).unwrap();
            for (index, (id, _)) in writes.iter().enumerate() {
                assert_eq!(store.read_manifest(id, "v1").is_ok(), index < complete);
            }
            assert_eq!(
                store.content_reservation_roots().unwrap().reservation_count,
                complete as u64
            );
            INLINE_FAULT.with(|fault| {
                *fault.borrow_mut() = Some((root.clone(), InlineFault::CatalogCertification));
            });
            assert!(
                store
                    .put_owner_write_content("a", "v1", writes[0].1)
                    .is_err()
            );
            for (id, bytes) in writes {
                store.put_owner_write_content(id, "v1", bytes).unwrap();
                assert_eq!(store.read_object_version(id, "v1").unwrap().1, bytes);
            }
            assert_eq!(
                store.content_reservation_roots().unwrap().reservation_count,
                2
            );
            assert!(store.scrub().unwrap().is_healthy());
        }
    }
}

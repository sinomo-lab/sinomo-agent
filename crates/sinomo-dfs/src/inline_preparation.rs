//! Split an admitted overwrite at the local content store. Only the blocking
//! owner of the original command can carry a binding back to a second pass.
//! No namespace row or journal frame is published in the first pass.

use crate::{
    DfsMessageCommand, DfsMutationLaneKey, DfsNamespaceCommand, DfsNamespaceOperation,
    DfsNamespaceRequestRecord, DfsNetworkMessage, DfsObjectId, DfsObjectMetadata, DfsVersion,
    LocalContentStore,
    content_store::{ContentManifest, INLINE_BLOB_SMALL_LIMIT_BYTES},
    protocol::DfsOwnerWriteContent,
};
use sinomo_core::node::NodeId;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::watch;

// At most 128 KiB of primary inline content per shard. Once full,
// an arriving request waits outside the shard instead of passing the
// earlier writes that must re-enter it to publish.
const MAX_PREPARATIONS_PER_SHARD: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    Planned,
    Storing,
    AwaitingPeers,
}

#[derive(Debug)]
pub(crate) struct Claim {
    // The root registry holds a Weak. Keep the very same scheduler across passes.
    _scheduler: Arc<crate::DfsMutationScheduler>,
    lane: DfsMutationLaneKey,
    requester: NodeId,
    id: String,
    path: String,
    // A predecessor only advises when the content disk is likely free.
    // Its result, proof and authorization never pass to this request.
    predecessor: Option<watch::Receiver<Progress>>,
    progress: watch::Sender<Progress>,
}

/// The mutation scheduler owns this bounded set. A worker (or the RPC
/// waiting for readmission) owns the strong reference. Dropping either on
/// cancellation releases the claim without requiring a running executor.
#[derive(Default, Debug)]
pub(crate) struct Preparations(Mutex<Vec<Weak<Claim>>>);

impl crate::DfsMutationScheduler {
    /// Called under mutation admission. Conflicting operations and status
    /// queries wait outside admission until the claim is dropped. Independent
    /// requests can plan immediately, then wait only for the peer send.
    pub(crate) fn begin_inline_preparation(
        self: &Arc<Self>,
        message: &DfsMessageCommand,
        candidate: Option<DfsMutationLaneKey>,
    ) -> Result<InlineWrite, watch::Receiver<Progress>> {
        use DfsNetworkMessage as Message;
        let (requester, id) = match &message.routed_message.message {
            Message::NamespaceRequest(ns) => (&ns.requesting_node_id, &ns.request_id),
            Message::DistributedWriteRequest(w)
            | Message::ExclusiveCreateRequest(w)
            | Message::RetainedWriteRequest(w) => (&w.request.requesting_node_id, &w.request_id),
            Message::StableWriteReconciliationRequest(q) => {
                (&q.requesting_node_id, &q.operation_id)
            }
            Message::StableNamespaceReconciliationRequest(q) => {
                (&q.requesting_node_id, &q.operation_id)
            }
            _ => return Ok(InlineWrite::Off),
        };
        let mut claims = self
            .preparations
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        claims.retain(|c| c.strong_count() != 0);
        let mut count = 0;
        let mut oldest = None;
        let mut predecessor = None;
        for prior in claims.iter().filter_map(Weak::upgrade) {
            if (&prior.requester == requester && &prior.id == id)
                || matches!(&message.routed_message.message, Message::NamespaceRequest(ns)
                    if prior.lane.file_system_id == ns.file_system_id
                        && matches!(&ns.operation, DfsNamespaceOperation::WriteFile { path, .. }
                            if *path == prior.path))
            {
                return Err(prior.progress.subscribe());
            }
            if candidate.as_ref() == Some(&prior.lane) {
                if count == 0 {
                    oldest = Some(prior.progress.subscribe());
                }
                count += 1;
                predecessor = Some(prior.progress.subscribe());
            }
        }
        let Message::NamespaceRequest(ns) = &message.routed_message.message else {
            return Ok(InlineWrite::Off);
        };
        let (
            Some(lane),
            DfsNamespaceOperation::WriteFile {
                path,
                bytes: DfsOwnerWriteContent::Inline(bytes),
                expected: None,
            },
        ) = (candidate, &ns.operation)
        else {
            return Ok(InlineWrite::Off);
        };
        if bytes.is_empty()
            || bytes.len() as u64 > INLINE_BLOB_SMALL_LIMIT_BYTES
            || message.routed_message.source_node_id != ns.requesting_node_id
        {
            return Ok(InlineWrite::Off);
        }
        if count >= MAX_PREPARATIONS_PER_SHARD {
            return Err(oldest.expect("a full shard has a first preparation"));
        }
        // Keep an uncontended write on the direct path. A preceding sync
        // counts as contention even if nobody else is waiting for the lane.
        // Once several writes are lined up, include the tail of that burst.
        if count < 2
            && !predecessor
                .as_ref()
                .is_some_and(|prior| *prior.borrow() == Progress::Storing)
            && !self.has_queued_shard_waiter(&lane)
        {
            return Ok(InlineWrite::Off);
        }
        let claim = Arc::new(Claim {
            _scheduler: Arc::clone(self),
            lane,
            requester: ns.requesting_node_id.clone(),
            id: ns.request_id.clone(),
            path: path.clone(),
            predecessor,
            progress: watch::channel(Progress::Planned).0,
        });
        claims.push(Arc::downgrade(&claim));
        Ok(InlineWrite::Candidate(claim))
    }
}

#[derive(Debug, Default)]
pub(crate) enum InlineWrite {
    #[default]
    Off,
    /// The durable owner version is occupied by a different body. This
    /// submission must not claim the original ID in the request ledger.
    BindingConflict,
    Candidate(Arc<Claim>),
    Store(Box<ContentWork>),
    Stored(Box<StoredContent>),
    Publishing(Arc<Claim>),
}

#[derive(Debug)]
pub(crate) struct ContentWork {
    claim: Arc<Claim>,
    store: LocalContentStore,
    object: DfsObjectId,
    base: DfsVersion,
    target: DfsVersion,
    bytes: bytes::Bytes,
}

#[derive(Debug)]
pub(crate) struct StoredContent {
    claim: Arc<Claim>,
    base: DfsVersion,
    object: DfsObjectId,
    target: DfsVersion,
    result: crate::content_store::Result<Option<PreparedBinding>>,
}

#[derive(Debug)]
pub(crate) struct PreparedBinding(ContentManifest);

impl PreparedBinding {
    pub(crate) fn manifest(&self) -> &ContentManifest {
        &self.0
    }
}

impl Claim {
    /// No admission, metadata checkout, content lock or blocking thread is
    /// held here. A cancelled or failed predecessor closes its sender, so
    /// the next operation can proceed even if no peer round took place.
    async fn wait_for_turn(&self) {
        if let Some(mut prior) = self.predecessor.clone() {
            let _ = prior
                .wait_for(|stage| *stage == Progress::AwaitingPeers)
                .await;
        }
    }

    fn matches(&self, requester: &NodeId, id: &str, path: &str) -> bool {
        self.requester == *requester && self.id == id && self.path == path
    }
}

impl ContentWork {
    pub(crate) async fn wait_for_turn(&self) {
        self.claim.wait_for_turn().await;
    }

    pub(crate) fn replan(self) -> Box<StoredContent> {
        self.finish(Ok(None))
    }

    fn finish(
        self,
        result: crate::content_store::Result<Option<PreparedBinding>>,
    ) -> Box<StoredContent> {
        Box::new(StoredContent {
            claim: self.claim,
            base: self.base,
            object: self.object,
            target: self.target,
            result,
        })
    }

    #[tracing::instrument(
        target = "sinomo.perf",
        level = "trace",
        name = "dfs.write.prepare_content",
        skip_all,
        fields(stage = "dfs.write.prepare_content")
    )]
    pub(crate) fn persist(self) -> Box<StoredContent> {
        self.claim.progress.send_replace(Progress::Storing);
        let manifest = self.store.put_owner_write_content(
            self.object.as_str(),
            self.target.as_str(),
            &self.bytes,
        );
        self.finish(manifest.map(|m| Some(PreparedBinding(m))))
    }
}

impl InlineWrite {
    pub(crate) fn peer_round_started(&self) {
        if let Self::Publishing(claim) = self {
            claim.progress.send_replace(Progress::AwaitingPeers);
        }
    }

    pub(crate) fn base_changed(
        &self,
        requester: &NodeId,
        id: &str,
        path: &str,
        current: Option<&DfsObjectMetadata>,
    ) -> bool {
        matches!(self, Self::Stored(s) if s.claim.matches(requester, id, path)
            && current.is_none_or(|row| row.object_id != s.object || row.version != s.base))
    }

    pub(crate) fn is_yielded(&self) -> bool {
        matches!(self, Self::Store(_))
    }

    pub(crate) fn restrict_to_fresh(&mut self, ns: &DfsNamespaceCommand, fresh: bool) {
        if let Self::Candidate(c) = self
            && c.id == ns.request_id
            && c.requester == ns.requesting_node_id
            && !fresh
        {
            *self = Self::Off;
        }
    }

    /// Only at the ordinary owner content boundary, after path resolution,
    /// operation admission, placement and base checks. A resumed request runs
    /// all of these checks again before using the result.
    pub(crate) fn content(
        &mut self,
        request: &DfsNamespaceRequestRecord,
        store: &LocalContentStore,
        object: &DfsObjectMetadata,
        target: &DfsVersion,
        bytes: &[u8],
    ) -> crate::content_store::Result<Option<ContentManifest>> {
        let DfsNamespaceOperation::WriteFile {
            path,
            bytes: DfsOwnerWriteContent::Inline(body),
            expected: None,
        } = &request.operation
        else {
            return Ok(None);
        };
        if object.path != *path || body.as_ref() != bytes || object.version == *target {
            return Ok(None);
        }
        let claim = match self {
            Self::Candidate(c) => c,
            Self::Stored(s) => &s.claim,
            _ => return Ok(None),
        };
        if !claim.matches(&request.requester_node_id, &request.request_id, path)
            || claim.lane.file_system_id != object.file_system_id
            || claim.lane.shard_id != request.authority_shard_id
        {
            return Ok(None);
        }
        match std::mem::take(self) {
            Self::Candidate(claim) => {
                *self = Self::Store(Box::new(ContentWork {
                    claim,
                    store: store.clone(),
                    object: object.object_id.clone(),
                    base: object.version.clone(),
                    target: target.clone(),
                    bytes: body.clone(),
                }));
            }
            Self::Stored(s)
                if s.base == object.version
                    && s.object == object.object_id
                    && s.target == *target =>
            {
                // Process I/O failures at the ordinary owner boundary as well.
                *self = Self::Publishing(s.claim);
                let Some(binding) = s.result? else {
                    return Ok(None);
                };
                if binding.0.size_bytes == bytes.len() as u64
                    && binding.0.content_hash == crate::content_hash(bytes)
                {
                    return store.verify_prepared_inline_binding(&binding);
                }
            }
            _ => {}
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DfsFileSystemId, DfsMessageExecutionScope, DfsMetadataShardId, DfsMutationScheduler,
    };
    use std::{future::Future, task::Poll};

    #[tokio::test]
    async fn independent_storage_waits_for_peer_send_or_departure_but_conflicts_wait_for_completion()
     {
        let key = DfsMutationLaneKey::new(
            DfsFileSystemId::from_legacy_named("prep").unwrap(),
            DfsMetadataShardId::new("root"),
        );
        let scope = DfsMessageExecutionScope::ExactShard {
            file_system_id: key.file_system_id.clone(),
            shard_id: key.shard_id.clone(),
        };
        let scheduler = Arc::new(DfsMutationScheduler::new());
        let requester = NodeId::from_legacy_named("writer").unwrap();
        let primary = NodeId::from_legacy_named("primary").unwrap();
        let command = |id: &str, path: &str| DfsMessageCommand {
            request_id: id.into(),
            routed_message: crate::routes::build_dfs_routed_message(
                &requester,
                &primary,
                1,
                1,
                DfsNetworkMessage::NamespaceRequest(DfsNamespaceCommand {
                    file_system_id: key.file_system_id.clone(),
                    request_id: id.into(),
                    requesting_node_id: requester.clone(),
                    include_metadata_journal_batches: false,
                    metadata_journal_after_sequences: vec![],
                    authority_shards: vec![],
                    coordinator_shard: None,
                    storage_revision: None,
                    operation: DfsNamespaceOperation::WriteFile {
                        path: path.into(),
                        expected: None,
                        bytes: DfsOwnerWriteContent::Inline("abc".into()),
                    },
                }),
            ),
        };
        let begin = |id: &str, path: &str| {
            scheduler.begin_inline_preparation(&command(id, path), Some(key.clone()))
        };
        let held = scheduler.admit(&scope).await.unwrap();
        assert!(matches!(begin("a", "/a"), Ok(InlineWrite::Off)));
        let mut queued = std::pin::pin!(scheduler.admit(&scope));
        std::future::poll_fn(|cx| {
            assert!(queued.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let candidate = |id: &str, path: &str| {
            let InlineWrite::Candidate(claim) = begin(id, path).unwrap() else {
                panic!("missing preparation")
            };
            claim
        };
        let first = candidate("a", "/a");
        let second = candidate("b", "/b");
        let third = candidate("c", "/c");
        // Overflow cannot take the synchronous path and monopolize the
        // shard while prior writes are waiting to publish.
        let filled = (3..MAX_PREPARATIONS_PER_SHARD)
            .map(|i| candidate(&format!("more-{i}"), &format!("/more-{i}")))
            .collect::<Vec<_>>();
        let mut overflow = begin("overflow", "/overflow").unwrap_err();
        drop(filled);
        let mut conflict = begin("d", "/a").unwrap_err();
        assert!(begin("a", "/changed").is_err());
        let mut start = std::pin::pin!(second.wait_for_turn());
        std::future::poll_fn(|cx| {
            assert!(start.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let publication = InlineWrite::Publishing(first);
        publication.peer_round_started();
        start.await;
        assert!(conflict.changed().await.is_ok());
        assert!(
            conflict.has_changed().is_ok(),
            "peer send did not free the path"
        );
        drop(publication);
        assert!(conflict.changed().await.is_err());
        while overflow.changed().await.is_ok() {}

        // A later operation also progresses when its predecessor was
        // cancelled before it had a chance to send anything.
        let fourth = candidate("d", "/d");
        drop(held);
        drop(queued.await.unwrap());
        drop(third);
        tokio::time::timeout(std::time::Duration::from_secs(1), fourth.wait_for_turn())
            .await
            .unwrap();
    }
}

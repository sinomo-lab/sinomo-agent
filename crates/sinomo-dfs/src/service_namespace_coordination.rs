//! Namespace shard selection and cross-shard coordination helpers.
//!
//! Routed namespace requests, POSIX operations, and ownership checks all need
//! the same view of metadata-shard impact and in-flight cross-shard locks. This
//! module keeps that coordination logic out of the generic inbound protocol
//! dispatcher while preserving a crate-local service API for higher-level DFS
//! operations.

use sinomo_core::node::NodeId;
use std::collections::BTreeSet;

use crate::service_state::DfsNamespaceOperationContext;
use crate::*;
use crate::{posix_model, posix_path};

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    pub(crate) fn replace_namespace_operation_context(
        &mut self,
        file_system_id: DfsFileSystemId,
        shards: Vec<DfsMetadataShardConfig>,
    ) -> Option<DfsNamespaceOperationContext> {
        self.namespace_execution
            .replace_context(Some(DfsNamespaceOperationContext {
                file_system_id,
                shards,
                placement_config: None,
            }))
    }

    pub(crate) fn restore_namespace_operation_context(
        &mut self,
        previous: Option<DfsNamespaceOperationContext>,
    ) {
        self.namespace_execution.replace_context(previous);
    }

    pub(crate) fn metadata_shard_config_snapshot(
        &mut self,
        file_system_id: &DfsFileSystemId,
    ) -> Result<Option<Vec<DfsMetadataShardConfig>>, DfsError> {
        let Some(kv) = self.control_plane.as_mut() else {
            return Ok(None);
        };
        DfsControlPlaneStore::new(kv.as_mut())
            .list_metadata_shards(file_system_id)
            .map(Some)
            .map_err(DfsError::from)
    }

    /// The storage-record revision a request to the primaries of `shards`
    /// carries: the highest revision at which this node's configuration
    /// projection holds one of their storage records. `None` without a
    /// control plane, without such a record, or when the projection cannot
    /// be read; the receiver then answers from its own projection as it is.
    pub(crate) fn storage_record_revision(
        &self,
        shards: &[DfsMetadataShardConfig],
    ) -> Option<sinomo_core::kv::KvRevision> {
        let snapshot = self.published_configuration_snapshot().ok().flatten()?;
        shards
            .iter()
            .filter_map(|shard| {
                snapshot
                    .entry(&metadata_shard_storage_key(
                        &shard.file_system_id,
                        &shard.shard_id,
                    ))
                    .flatten()
                    .map(|entry| entry.modify_revision)
            })
            .max()
    }

    pub(crate) fn namespace_shards_for_normalized_paths_from_snapshot<'a>(
        file_system_id: &DfsFileSystemId,
        shards: &[DfsMetadataShardConfig],
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        let mut selected = Vec::new();
        for path in paths {
            let Some(shard) =
                crate::control_plane::select_metadata_shard_config_for_path_strict_default_sifs_split(
                    file_system_id,
                    shards,
                    path,
                )
                .map_err(DfsError::from)?
            else {
                continue;
            };
            if !selected
                .iter()
                .any(|existing: &DfsMetadataShardConfig| existing.shard_id == shard.shard_id)
            {
                selected.push(shard);
            }
        }
        Ok(selected)
    }

    pub(crate) fn normalized_namespace_paths<'a>(
        paths: impl IntoIterator<Item = &'a str>,
        include_parents: bool,
        operation: &'static str,
    ) -> Result<Vec<String>, DfsError> {
        let mut seen = BTreeSet::new();
        let mut candidates = Vec::new();
        for path in paths {
            let normalized = posix_path::normalized_posix_path_key(path).ok_or_else(|| {
                DfsError::Distributed {
                    message: format!("invalid namespace {operation} path: {path}"),
                }
            })?;
            if seen.insert(normalized.clone()) {
                candidates.push(normalized.clone());
            }
            if include_parents
                && let Some(parent) = posix_path::parent_posix_path(&normalized)
                && seen.insert(parent.clone())
            {
                candidates.push(parent);
            }
        }
        Ok(candidates)
    }

    /// Whether this node answers the job phase `command` to
    /// `requester_node_id`: only the current primary of the job's coordinator
    /// shard, the shard that holds the job, in this node's own projection,
    /// is answered. The phase carries the record of that shard as its sender
    /// holds it. A host whose projection held the shard at an older epoch
    /// waited on its projection before admission; a plain service reads its
    /// latest view once. Returns the refusal, which names this node's record,
    /// or `None` when the sender is answered or the operation is no job
    /// phase.
    pub(crate) fn job_phase_coordinator_rejection(
        &mut self,
        command: &DfsNamespaceCommand,
        requester_node_id: &NodeId,
    ) -> Result<Option<String>, DfsError> {
        let operation = &command.operation;
        // The adoption proof is a read; it changes nothing it is sent again.
        if !crate::service_routed_namespace::namespace_operation_is_job_phase(operation)
            || matches!(
                operation,
                DfsNamespaceOperation::VerifyObjectFamilyAdoption { .. }
            )
            || self.control_plane.is_none()
        {
            return Ok(None);
        }
        let Some(stamp) = command.coordinator_shard.as_ref() else {
            return Ok(Some(
                "job phase carries no record of its job's coordinator shard".into(),
            ));
        };
        if stamp.file_system_id != command.file_system_id {
            return Ok(Some(format!(
                "job phase names coordinator shard {} of another filesystem",
                stamp.shard_id
            )));
        }
        let mut current = self.current_metadata_shard_record(stamp)?;
        if current
            .as_ref()
            .is_none_or(|current| current.epoch < stamp.epoch)
            && self.refresh_control_plane_latest().is_ok()
        {
            current = self.current_metadata_shard_record(stamp)?;
        }
        let Some(current) = current else {
            return Ok(Some(format!(
                "job phase coordinator shard {} has no record here",
                stamp.shard_id
            )));
        };
        if current.primary_node_id != *requester_node_id {
            return Ok(Some(format!(
                "job phase sender {requester_node_id} is not the primary of coordinator shard {}: this node's record names {} at epoch {}, the sender's {} at epoch {}",
                current.shard_id,
                current.primary_node_id,
                current.epoch,
                stamp.primary_node_id,
                stamp.epoch
            )));
        }
        // The stamped shard must be the one that holds the job the phase
        // names, where the phase names it.
        let job_path: &str = match operation {
            DfsNamespaceOperation::AdoptObjectAtPath {
                source: Some(source),
                ..
            } => &source.binding.job_root,
            DfsNamespaceOperation::AdoptObjectAtPath {
                source_offer: Some(source_offer),
                ..
            } => {
                let job = &source_offer.job_offer.job_config;
                if job.file_system_id != command.file_system_id || job.shard_id != stamp.shard_id {
                    return Ok(Some(format!(
                        "adoption offer's job shard {} is not its coordinator shard {}",
                        job.shard_id, stamp.shard_id
                    )));
                }
                return Ok(None);
            }
            DfsNamespaceOperation::ParentCountParticipant { participant, .. } => {
                &participant.binding.root_path
            }
            DfsNamespaceOperation::ReleaseDirectoryMoveDestination { reservation } => {
                match reservation.directory_move_destination_reservation() {
                    Some(reservation) => reservation.source_root,
                    None => return Ok(Some("destination release carries no reservation".into())),
                }
            }
            DfsNamespaceOperation::AdoptHardlinkAlias { source_path, .. } => source_path,
            // The fence and finalization phases do not name their job's
            // root: the stamped coordinator shard is their authority.
            _ => return Ok(None),
        };
        let Some(normalized) = posix_path::normalized_posix_path_key(job_path) else {
            return Ok(Some(format!(
                "job phase names an invalid job root: {job_path}"
            )));
        };
        let kv = self
            .control_plane
            .as_mut()
            .expect("control plane checked above");
        let shard = DfsControlPlaneStore::new(kv.as_mut())
            .select_metadata_shard_for_path_strict_default_sifs_split(
                &command.file_system_id,
                &normalized,
            )
            .map_err(DfsError::from)?;
        if shard
            .as_ref()
            .is_none_or(|shard| shard.shard_id != stamp.shard_id)
        {
            return Ok(Some(format!(
                "job root {normalized} is not on coordinator shard {}",
                stamp.shard_id
            )));
        }
        Ok(None)
    }

    /// This node's current record of `stamp`'s shard.
    fn current_metadata_shard_record(
        &mut self,
        stamp: &DfsMetadataShardConfig,
    ) -> Result<Option<DfsMetadataShardConfig>, DfsError> {
        let kv = self
            .control_plane
            .as_mut()
            .expect("job phase authorization needs a control plane");
        DfsControlPlaneStore::new(kv.as_mut())
            .get_metadata_shard(&stamp.file_system_id, &stamp.shard_id)
            .map_err(DfsError::from)
    }

    /// The metadata shards a namespace operation can mutate: the shards of
    /// every involved path plus their parents (parent records share the
    /// child's prefix shard except at shard-boundary anchors).
    #[cfg(test)]
    pub(crate) fn affected_namespace_shards(
        &mut self,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        if self.control_plane.is_none() {
            return Ok(Vec::new());
        }
        let Some(shards) = self.metadata_shard_config_snapshot(file_system_id)? else {
            return Ok(Vec::new());
        };
        Self::affected_namespace_shards_from_snapshot(file_system_id, operation, &shards)
    }

    /// Resolves an operation against one immutable shard configuration view.
    ///
    /// Routed handlers use this after validating the request's authority
    /// stamps, then retain the same snapshot through path planning and the
    /// durable prepare. This prevents one operation from repeatedly rebuilding
    /// the same cluster-KV projection and also prevents it from mixing epochs.
    pub(crate) fn affected_namespace_shards_from_snapshot(
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
        shards: &[DfsMetadataShardConfig],
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        let candidates = match operation {
            DfsNamespaceOperation::AdoptObjectAtPath { object, .. }
                if file_system_id == &sifs_file_system_id() && object.kind == DfsObjectKind::Directory => {
                // The exact original directory job binds any foreign parent
                // participant; destination adoption never writes that parent.
                Self::normalized_namespace_paths([object.path.as_str()], false, "directory adoption")?
            }
            DfsNamespaceOperation::ParentCountParticipant { participant, .. } => {
                Self::normalized_namespace_paths([participant.expected.path.as_str()], false, "parent participant")?
            }
            DfsNamespaceOperation::ReleaseDirectoryMoveDestination { reservation } => {
                Self::normalized_namespace_paths([reservation.root_path.as_str()], false, "destination reservation")?
            }
            DfsNamespaceOperation::BeginContentCopy { path, .. } => {
                Self::normalized_namespace_paths([path.as_str()], false, "file restore")?
            }
            DfsNamespaceOperation::ContentReference { request } => {
                Self::normalized_namespace_paths([request.path.as_str()], false, "file history")?
            }
            DfsNamespaceOperation::LookupPath { path, .. }
            | DfsNamespaceOperation::WriteFile { path, .. }
            | DfsNamespaceOperation::ReconcilePlacement { path, .. }
            | DfsNamespaceOperation::AbortPendingWrite { path, .. }
            | DfsNamespaceOperation::AdvisoryLock { path, .. }
            | DfsNamespaceOperation::FileSync { path, .. }
            | DfsNamespaceOperation::DirectorySync { path, .. } => {
                Self::normalized_namespace_paths([path.as_str()], false, "operation")?
            }
            DfsNamespaceOperation::VerifyObjectFamilyAdoption { object, .. } => {
                Self::normalized_namespace_paths([object.path.as_str()], false, "operation")?
            }
            DfsNamespaceOperation::LookupPaths { paths } => Self::normalized_namespace_paths(
                paths.iter().map(String::as_str),
                false,
                "operation",
            )?,
            DfsNamespaceOperation::CommitLocalEventualBatch { transaction, .. } => {
                // The batch already includes every parent record it changes.
                // Adding those records' parents again would incorrectly pull
                // the root shard into a batch touching the /services directory.
                Self::normalized_namespace_paths(
                    transaction
                        .objects
                        .iter()
                        .map(|object| object.path.as_str()),
                    false,
                    "local-eventual batch",
                )?
            }
            _ => Self::normalized_namespace_paths(operation.involved_paths(), true, "operation")?,
        };
        Self::namespace_shards_for_normalized_paths_from_snapshot(
            file_system_id,
            shards,
            candidates.iter().map(String::as_str),
        )
    }

    /// Resolve the shard that stores the transaction's exact object records.
    ///
    /// Unlike affected-operation routing, this deliberately does not add each
    /// object's parent. A shard-boundary parent touch is deferred to that
    /// parent's authority and is not part of the child transaction.
    /// `shards` is the request's already validated authority subset, so it
    /// need not contain sibling or parent shards from the complete catalog.
    pub(crate) fn namespace_transaction_shards_from_snapshot(
        file_system_id: &DfsFileSystemId,
        transaction: &DfsNamespaceTransaction,
        shards: &[DfsMetadataShardConfig],
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        let candidates = Self::normalized_namespace_paths(
            transaction
                .objects
                .iter()
                .map(|object| object.path.as_str()),
            false,
            "transaction",
        )?;
        let mut selected = Vec::new();
        for path in candidates {
            let Some(shard) = crate::control_plane::select_metadata_shard_config_for_path(
                file_system_id,
                shards,
                &path,
            )
            .map_err(DfsError::from)?
            else {
                continue;
            };
            if !selected
                .iter()
                .any(|existing: &DfsMetadataShardConfig| existing.shard_id == shard.shard_id)
            {
                selected.push(shard);
            }
        }
        Ok(selected)
    }

    /// The shard(s) directly covering read-only namespace paths.
    ///
    /// Lookup and sync operations do not mutate parent directory records. If a
    /// split-prefix path and its parent are owned by different primaries, using
    /// the broader mutation shard set can make primaries redirect a read-only
    /// request back and forth forever.
    pub fn namespace_shards_for_exact_paths<'a>(
        &mut self,
        file_system_id: &DfsFileSystemId,
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<DfsMetadataShardConfig>, DfsError> {
        if self.control_plane.is_none() {
            return Ok(Vec::new());
        }
        let candidates = Self::normalized_namespace_paths(paths, false, "operation")?;
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let Some(shards) = self.metadata_shard_config_snapshot(file_system_id)? else {
            return Ok(Vec::new());
        };
        Self::namespace_shards_for_normalized_paths_from_snapshot(
            file_system_id,
            &shards,
            candidates.iter().map(String::as_str),
        )
    }

    /// Validates the source side of a coordinated rename and resolves the
    /// single foreign destination primary before handing off to the
    /// cross-shard coordinator.
    pub(crate) fn namespace_coordinator_dispatch_rename(
        &mut self,
        file_system_id: &DfsFileSystemId,
        from: &str,
        to: &str,
    ) -> posix_model::Result<()> {
        self.namespace_coordinator_dispatch_rename_with_pending_replay(
            file_system_id,
            from,
            to,
            None,
        )
    }

    pub(crate) fn namespace_coordinator_dispatch_rename_with_pending_replay(
        &mut self,
        file_system_id: &DfsFileSystemId,
        from: &str,
        to: &str,
        pending_request: Option<&DfsNamespaceRequestRecord>,
    ) -> posix_model::Result<()> {
        if self.routed_namespace_settle_depth >= DFS_MAX_NESTED_NAMESPACE_COORDINATION_DEPTH {
            return Err(posix_model::DfsPosixError::Dfs(DfsError::Busy {
                path: from.to_string(),
            }));
        }
        // A shard transfer may have committed through the control-plane Raft
        // store while this service still holds an older local KV view. Refresh
        // before deciding which side owns the source; otherwise two stale
        // primaries can redirect a cross-shard rename back and forth.
        self.refresh_control_plane_latest()?;
        if self.resume_running_cross_shard_namespace_job_for_paths(
            file_system_id,
            from,
            to,
            &[
                DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries,
                DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries,
            ],
        )? {
            return Ok(());
        }
        if let Some(request) = pending_request
            && self.completed_cross_shard_namespace_job_for_paths_since(
                file_system_id,
                from,
                Some(to),
                &[
                    DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries,
                    DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries,
                ],
                request.created_at,
                &DfsNamespaceJobOrigin::from_request(request),
            )?
        {
            // The source-side operation can finish its durable saga before a
            // response retry observes and completes the outer durable request.
            // A completed job created by this same pending admission is the
            // canonical success witness; do not reinterpret the exact replay
            // as a fresh rename after the source path has been evicted.
            return Ok(());
        }
        let directory_rename = file_system_id == &sifs_file_system_id()
            && self.lookup_sifs_path(from)?.is_some_and(|source| source.kind == DfsObjectKind::Directory);
        let destination_primary = self.namespace_coordinator_foreign_primary(
            file_system_id, from, to, directory_rename,
        )?;
        let Some(destination_primary) = destination_primary else {
            return self.posix_rename_local(from, to).map(drop);
        };
        self.coordinate_cross_shard_rename(from, to, destination_primary)
    }

    pub(crate) fn namespace_coordinator_dispatch_hardlink(
        &mut self,
        file_system_id: &DfsFileSystemId,
        existing_path: &str,
        link_path: &str,
    ) -> posix_model::Result<()> {
        if self.routed_namespace_settle_depth >= DFS_MAX_NESTED_NAMESPACE_COORDINATION_DEPTH {
            #[cfg(test)]
            if let Some((root, _)) = self.native_publication_owner_for_observation() {
                crate::native_boundary_diagnostics::record(
                    &root,
                    "hardlink-coordination-depth",
                    || {
                        serde_json::json!({
                            "node": self.node_id, "existing_path": existing_path, "link_path": link_path,
                            "depth": self.routed_namespace_settle_depth,
                        })
                    },
                    true,
                );
            }
            return Err(posix_model::DfsPosixError::Dfs(DfsError::Busy {
                path: existing_path.to_string(),
            }));
        }
        self.refresh_control_plane_latest()?;
        if self.resume_running_cross_shard_namespace_job_for_paths(
            file_system_id,
            existing_path,
            link_path,
            &[DfsNamespaceJobKind::HardlinkAcrossShardPrimaries],
        )? {
            return Ok(());
        }
        let destination_primary =
            self.namespace_coordinator_foreign_primary(file_system_id, existing_path, link_path, false)?;
        let Some(destination_primary) = destination_primary else {
            return self
                .posix_hardlink_local(existing_path, link_path)
                .map(drop);
        };
        self.coordinate_cross_shard_hardlink(existing_path, link_path, destination_primary)
    }

    /// For a two-path coordinated operation: every shard on the source side
    /// must be owned by this node, and the destination side must resolve to
    /// at most one foreign primary.
    fn namespace_coordinator_foreign_primary(
        &mut self,
        file_system_id: &DfsFileSystemId,
        source_path: &str,
        destination_path: &str,
        directory_rename: bool,
    ) -> posix_model::Result<Option<NodeId>> {
        if self.control_plane.is_none() {
            return Ok(None);
        }
        let source_paths = Self::normalized_namespace_paths([source_path], false, "operation")?;
        let mut destination_paths =
            Self::normalized_namespace_paths([destination_path], false, "operation")?;
        let Some(shards) = self.metadata_shard_config_snapshot(file_system_id)? else {
            return Ok(None);
        };
        let source_shards = Self::namespace_shards_for_normalized_paths_from_snapshot(
            file_system_id,
            &shards,
            source_paths.iter().map(String::as_str),
        )?;
        if let Some(shard) = source_shards
            .iter()
            .find(|shard| shard.primary_node_id != self.node_id)
        {
            return Err(posix_model::DfsPosixError::Dfs(DfsError::StaleOwnerEpoch {
                file_system_id: file_system_id.clone(),
                local_node_id: self.node_id.clone(),
                primary_node_id: shard.primary_node_id.clone(),
                epoch: shard.epoch,
            }));
        }
        let mut destination_shards = Self::namespace_shards_for_normalized_paths_from_snapshot(
            file_system_id, &shards, destination_paths.iter().map(String::as_str),
        )?;
        let distributed_directory = directory_rename && source_shards.iter().any(|source|
            destination_shards.iter().any(|destination| source.shard_id != destination.shard_id));
        if !distributed_directory {
            destination_paths = Self::normalized_namespace_paths([destination_path], true, "operation")?;
            destination_shards = Self::namespace_shards_for_normalized_paths_from_snapshot(
                file_system_id, &shards, destination_paths.iter().map(String::as_str),
            )?;
        }
        // The counted directory saga separately declares/reserves foreign
        // parents before child effects. Only its destination row selects the
        // adoption owner; other operations retain the original parent gate.
        let mut foreign_primary: Option<NodeId> = None;
        for shard in destination_shards {
            if shard.primary_node_id == self.node_id {
                continue;
            }
            match &foreign_primary {
                Some(existing) if existing != &shard.primary_node_id => {
                    return Err(posix_model::DfsPosixError::InvalidPath {
                        path: format!(
                            "{destination_path} spans metadata shards with different primaries"
                        ),
                    });
                }
                _ => foreign_primary = Some(shard.primary_node_id),
            }
        }
        if foreign_primary.is_none()
            && let Some(destination) = Self::namespace_shards_for_normalized_paths_from_snapshot(
                file_system_id,
                &shards,
                destination_paths.first().map(String::as_str),
            )?
            .first()
            && source_shards
                .iter()
                .any(|source| source.shard_id != destination.shard_id)
        {
            // One process may own different physical metadata shards. Their
            // writers and journal cuts still require the existing move saga;
            // sharing a node cannot make one local transaction atomic.
            return Ok(Some(destination.primary_node_id.clone()));
        }
        Ok(foreign_primary)
    }

    // Main callers retain an inspection-only job projection. The existing
    // authoritative read request checks the resident owner's current guards;
    // Core and served reads keep the local guard below.
    pub(crate) fn ensure_distributed_read_path_not_in_cross_shard_flight(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
    ) -> Result<(), DfsError> {
        if self.transport.delegates_local_namespace_authority() {
            return Ok(());
        }
        self.ensure_path_not_in_cross_shard_flight(file_system_id, path)
    }

    pub(crate) fn ensure_path_not_in_cross_shard_flight(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
    ) -> Result<(), DfsError> {
        if self.cross_shard_namespace_locks.is_empty() {
            return Ok(());
        }
        let Some(normalized) = posix_path::normalized_posix_path_key(path) else {
            return Ok(());
        };
        let blocked = self
            .cross_shard_namespace_locks
            .blocks(file_system_id, &normalized);
        if blocked {
            self.report_refusing_locks(file_system_id, &normalized, false);
            #[cfg(test)]
            if let Some((root, _)) = self.native_publication_owner_for_observation() {
                crate::native_boundary_diagnostics::record(
                    &root,
                    "namespace-path-blocked",
                    || {
                        serde_json::json!({
                            "node": self.node_id, "file_system_id": file_system_id, "path": path,
                            "locks": format!("{:?}", self.cross_shard_namespace_locks),
                        })
                    },
                    true,
                );
            }
            return Err(DfsError::Busy {
                path: path.to_string(),
            });
        }
        Ok(())
    }

    /// The fence of a mutation that adds an entry: the two-way rule on the
    /// entry's path and on its parent, whose times and counts the mutation
    /// also publishes. The serving primary applies it at admission, before
    /// any effect; a lookup that passes for the parent grants nothing. A
    /// move's own steps do not create through this path: adoption, eviction
    /// and parent counts are authenticated job commands.
    pub(crate) fn ensure_new_entry_not_in_cross_shard_flight(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
    ) -> Result<(), DfsError> {
        self.ensure_path_not_in_cross_shard_flight(file_system_id, path)?;
        if let Some(parent) = posix_path::parent_posix_path(path) {
            self.ensure_path_not_in_cross_shard_flight(file_system_id, &parent)?;
        }
        Ok(())
    }

    /// [`Self::ensure_path_not_in_cross_shard_flight`] for a lookup of one
    /// path: only a path at or under a moving path is refused (see
    /// [`DfsCrossShardNamespaceLockRegistry::blocks_lookup`]).
    pub(crate) fn ensure_lookup_path_not_in_cross_shard_flight(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
    ) -> Result<(), DfsError> {
        if self.cross_shard_namespace_locks.is_empty() {
            return Ok(());
        }
        let Some(normalized) = posix_path::normalized_posix_path_key(path) else {
            return Ok(());
        };
        let blocked = self
            .cross_shard_namespace_locks
            .blocks_lookup(file_system_id, &normalized);
        if blocked {
            self.report_refusing_locks(file_system_id, &normalized, true);
            #[cfg(test)]
            if let Some((root, _)) = self.native_publication_owner_for_observation() {
                crate::native_boundary_diagnostics::record(
                    &root,
                    "namespace-path-blocked",
                    || {
                        serde_json::json!({
                            "node": self.node_id, "file_system_id": file_system_id, "path": path,
                            "locks": format!("{:?}", self.cross_shard_namespace_locks),
                        })
                    },
                    true,
                );
            }
            return Err(DfsError::Busy {
                path: path.to_string(),
            });
        }
        Ok(())
    }

    /// Report the locks that refuse `path` to the refusal scope of the
    /// request that meets them (see `maintenance/guard_waits.rs`).
    pub(crate) fn report_refusing_locks(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
        lookup: bool,
    ) {
        for (job_id, shard_id) in self
            .cross_shard_namespace_locks
            .blocking_jobs(file_system_id, path, lookup)
        {
            crate::maintenance::guard_waits::report_refusing_guard(
                crate::maintenance::guard_waits::DfsRefusingGuard::Lock {
                    job_id,
                    shard_id,
                    path: path.to_owned(),
                },
            );
        }
    }

    pub(crate) fn ensure_object_not_in_cross_shard_flight(
        &self,
        object: &DfsObjectMetadata,
    ) -> Result<(), DfsError> {
        self.ensure_path_not_in_cross_shard_flight(&object.file_system_id, &object.path)
    }

    /// Whether this node is the metadata write authority for the object's
    /// path: the configured metadata-shard primary, or the local service
    /// itself when no cluster shard configuration exists.
    pub(crate) fn is_local_metadata_primary_for_object(
        &mut self,
        object: &DfsObjectMetadata,
    ) -> Result<bool, DfsError> {
        Ok(match self.select_metadata_shard_for_object(object)? {
            Some(shard) => shard.primary_node_id == self.node_id,
            None => true,
        })
    }
}

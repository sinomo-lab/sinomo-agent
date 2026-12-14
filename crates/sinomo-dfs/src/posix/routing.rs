//! Routed namespace helpers for the POSIX facade.
//!
//! These helpers keep SIFS metadata-shard routing, read freshness, and routed
//! mutation replay together. A read adds no deadline of its own. The parent `posix` module owns local
//! namespace operations and cross-shard sagas; this module decides when those
//! operations should run locally or be sent to another shard primary.

use super::POSIX_READ_NO_BUDGET;
use crate::namespace::{SIFS_SERVICES_PATH, SIFS_USERS_PATH};
use crate::posix_model::{DfsPosixError, DfsStat, Result, posix_error_for_namespace_rejection};
use crate::posix_path::{
    normalize_posix_path, normalized_posix_path_key, parent_posix_path,
    posix_path_is_at_or_under_prefix,
};
use crate::service_record_follow::DfsFollowedNamespaceRoute;
use crate::{
    DFS_NO_CALLER_BUDGET, DfsControlPlaneStore, DfsError, DfsMessageTransport,
    DfsMetadataShardConfig, DfsNamespaceJobKind, DfsNamespaceJobRecord, DfsNamespaceOperation,
    DfsNamespaceResult, DfsObjectKind, DfsObjectMetadata, DfsPosixCoordinationResult,
    DfsReadRangeData, NetworkedDfsService, sifs_file_system_id,
};
use sinomo_core::node::NodeId;

/// Possible owners of an immediate directory child under one exact catalog.
/// A prefix boundary can own that child; deeper disjoint prefixes cannot.
/// Hash assignments may select any child and retain the root fallback.
pub(crate) fn directory_child_authority_shards<'a>(
    path: &str,
    configs: &'a [DfsMetadataShardConfig],
) -> Result<Vec<&'a DfsMetadataShardConfig>> {
    let path = normalize_posix_path(path)?;
    let directory_owner = crate::select_metadata_shard_config_for_path_strict_default_sifs_split(
        &sifs_file_system_id(),
        configs,
        &path,
    )
    .map_err(DfsError::from)?
    .ok_or_else(|| DfsPosixError::InvalidPath { path: path.clone() })?;
    Ok(configs
        .iter()
        .filter(|shard| {
            shard.shard_id == directory_owner.shard_id
                || match &shard.assignment {
                    crate::DfsMetadataShardAssignment::PathPrefix { prefix } => {
                        normalize_posix_path(prefix).is_ok_and(|prefix| {
                            parent_posix_path(&prefix).as_deref() == Some(path.as_str())
                        })
                    }
                    crate::DfsMetadataShardAssignment::NameHashRange { .. } => true,
                    crate::DfsMetadataShardAssignment::Root => matches!(
                        &directory_owner.assignment,
                        crate::DfsMetadataShardAssignment::NameHashRange { .. }
                    ),
                }
        })
        .collect())
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    /// A live assignment-boundary directory needs no child/parent mutation.
    /// Observe it at its current owner before requesting that wider footprint.
    /// None leaves ordinary paths unchanged; Some(false) is authoritative
    /// evidence against accepting a cached local directory after a failure.
    pub(super) fn routed_mkdir_boundary_directory_exists(
        &mut self,
        path: &str,
        shard: &DfsMetadataShardConfig,
    ) -> Result<Option<bool>> {
        let crate::DfsMetadataShardAssignment::PathPrefix { prefix } = &shard.assignment else {
            return Ok(None);
        };
        if normalize_posix_path(prefix)? != path {
            return Ok(None);
        }
        let object = self.route_namespace_lookup_path_to_metadata_primary(
            sifs_file_system_id(),
            shard.primary_node_id.clone(),
            path.to_owned(),
            POSIX_READ_NO_BUDGET,
        )?;
        Ok(Some(object.is_some_and(|object| {
            object.kind == DfsObjectKind::Directory
        })))
    }

    /// Run one local-primary read against a single durable metadata cut.
    ///
    /// A short-lived client backend may share shard files with the resident
    /// daemon. The first snapshot refresh observes any commit that completed
    /// before this read, after which the component walk can safely reuse the
    /// resident tables. Without this scope, every path component repeats the
    /// checkpoint/snapshot/log generation probes; that is especially costly
    /// on NTFS. Remote-primary reads retain their authority lookup unchanged.
    pub(super) fn with_local_primary_metadata_read_snapshot<R>(
        &mut self,
        path: &str,
        operation: impl FnOnce(&mut Self, Option<&[DfsMetadataShardConfig]>) -> Result<R>,
    ) -> Result<R> {
        self.with_local_primary_read_snapshot(path, false, operation)
    }

    pub(super) fn with_local_primary_stat_read_snapshot<R>(
        &mut self,
        path: &str,
        operation: impl FnOnce(&mut Self, Option<&[DfsMetadataShardConfig]>) -> Result<R>,
    ) -> Result<R> {
        self.with_local_primary_read_snapshot(path, true, operation)
    }

    fn with_local_primary_read_snapshot<R>(
        &mut self,
        path: &str,
        stat: bool,
        operation: impl FnOnce(&mut Self, Option<&[DfsMetadataShardConfig]>) -> Result<R>,
    ) -> Result<R> {
        let path = normalize_posix_path(path)?;
        let shard_snapshot = self.refresh_sifs_metadata_shards()?;
        let local_primary = match shard_snapshot.as_deref() {
            Some(shards) => self
                .routed_namespace_primary_for_path_from_snapshot(&path, shards)?
                .is_none(),
            None => true,
        };
        let pinned = local_primary && self.metadata_backend.is_some();
        if pinned {
            let backend = self
                .metadata_backend
                .as_mut()
                .expect("metadata backend presence checked before read snapshot");
            if stat {
                backend.begin_stat_read_snapshot_for_path(&sifs_file_system_id(), &path)
            } else {
                backend.begin_consistent_read_snapshot_for_path(&sifs_file_system_id(), &path)
            }
            .map_err(DfsPosixError::from)?;
        }

        let enclosing = std::mem::replace(&mut self.read_shard_snapshot, shard_snapshot.clone());
        let result = operation(self, shard_snapshot.as_deref());
        self.read_shard_snapshot = enclosing;
        if pinned {
            let backend = self
                .metadata_backend
                .as_mut()
                .expect("pinned metadata backend remains installed");
            if stat {
                backend.end_stat_read_snapshot_for_path(&sifs_file_system_id(), &path);
            } else {
                backend.end_consistent_read_snapshot_for_path(&sifs_file_system_id(), &path);
            }
        }
        result
    }

    /// The metadata-shard primary to route a namespace mutation to, or `None`
    /// when this node is itself the namespace authority for the path (or no
    /// cluster shard configuration exists).
    pub(super) fn routed_namespace_primary_for_path(
        &mut self,
        path: &str,
    ) -> Result<Option<NodeId>> {
        Ok(self
            .routed_namespace_shard_for_path(path)?
            .map(|shard| shard.primary_node_id))
    }

    pub(super) fn routed_namespace_shard_for_path(
        &mut self,
        path: &str,
    ) -> Result<Option<DfsMetadataShardConfig>> {
        let shard = self.select_sifs_metadata_shard_for_path_fresh(path)?;
        Ok(match shard {
            Some(shard)
                if shard.primary_node_id != self.node_id
                    || self.transport.delegates_local_namespace_authority() =>
            {
                Some(shard)
            }
            _ => None,
        })
    }

    /// The shard this requester's projection routes `path` to.
    pub(crate) fn projected_namespace_shard_for_path(
        &mut self,
        path: &str,
    ) -> std::result::Result<Option<DfsMetadataShardConfig>, DfsError> {
        self.select_sifs_metadata_shard_for_path_fresh(path)
            .map_err(crate::service_routed_namespace::dfs_error_from_posix_namespace_sync)
    }

    fn select_sifs_metadata_shard_for_path_fresh(
        &mut self,
        path: &str,
    ) -> Result<Option<DfsMetadataShardConfig>> {
        let Some(shards) = self.refresh_sifs_metadata_shards()? else {
            return Ok(None);
        };
        self.select_sifs_metadata_shard_for_path_from_snapshot(path, &shards)
    }

    pub(super) fn refresh_sifs_metadata_shards(
        &mut self,
    ) -> Result<Option<Vec<DfsMetadataShardConfig>>> {
        if self.control_plane.is_none() {
            return Ok(None);
        }
        let shards = {
            let kv = self
                .control_plane
                .as_mut()
                .expect("control plane checked before metadata shard refresh");
            DfsControlPlaneStore::new(kv.as_mut())
                .list_metadata_shards(&sifs_file_system_id())
                .map_err(DfsError::from)?
        };
        Ok(Some(shards))
    }

    pub(super) fn select_sifs_metadata_shard_for_path_from_snapshot(
        &self,
        path: &str,
        shards: &[DfsMetadataShardConfig],
    ) -> Result<Option<DfsMetadataShardConfig>> {
        let selected =
            crate::control_plane::select_metadata_shard_config_for_path_strict_default_sifs_split(
                &sifs_file_system_id(),
                shards,
                path,
            )
            .map_err(DfsError::from)?;
        self.reject_stale_default_sifs_root_fallback(path, selected.as_ref())?;
        Ok(selected)
    }

    fn reject_stale_default_sifs_root_fallback(
        &self,
        path: &str,
        selected: Option<&DfsMetadataShardConfig>,
    ) -> Result<()> {
        let Some((expected_shard_id, expected_prefix)) = default_sifs_split_shard_for_path(path)
        else {
            return Ok(());
        };
        // An explicit nested prefix or hash assignment is a valid authority.
        // This compatibility guard rejects only a fallback to the root when
        // the default split is known locally but missing from the projection.
        if selected.is_some_and(|shard| {
            shard.shard_id == expected_shard_id
                || !matches!(shard.assignment, crate::DfsMetadataShardAssignment::Root)
        }) {
            return Ok(());
        }
        let Some(metadata_backend) = self.metadata_backend.as_deref() else {
            return Ok(());
        };
        let expected_file_system_id = sifs_file_system_id();
        let local_has_expected_shard =
            metadata_backend
                .metadata_shard_statuses()?
                .iter()
                .any(|status| {
                    status.shard_id.0.as_str() == expected_shard_id
                        && status.file_system_id.as_ref() == Some(&expected_file_system_id)
                });
        if !local_has_expected_shard {
            return Ok(());
        }
        Err(DfsError::Distributed {
            message: format!(
                "raft node is busy at metadata shard config incomplete for {path}: missing default {expected_shard_id} shard for {expected_prefix}"
            ),
        }
        .into())
    }

    pub(super) fn routed_namespace_primary_for_path_from_snapshot(
        &self,
        path: &str,
        shards: &[DfsMetadataShardConfig],
    ) -> Result<Option<NodeId>> {
        Ok(
            match self.select_sifs_metadata_shard_for_path_from_snapshot(path, shards)? {
                Some(shard)
                    if shard.primary_node_id != self.node_id
                        || self.transport.delegates_local_namespace_authority() =>
                {
                    Some(shard.primary_node_id)
                }
                _ => None,
            },
        )
    }

    pub(super) fn routed_namespace_shard_for_path_from_snapshot(
        &self,
        path: &str,
        shards: &[DfsMetadataShardConfig],
    ) -> Result<Option<DfsMetadataShardConfig>> {
        Ok(
            match self.select_sifs_metadata_shard_for_path_from_snapshot(path, shards)? {
                Some(shard)
                    if shard.primary_node_id != self.node_id
                        || self.transport.delegates_local_namespace_authority() =>
                {
                    Some(shard)
                }
                _ => None,
            },
        )
    }

    /// Resolve every path in one compound namespace decision from the same
    /// freshly loaded shard-config snapshot. A rename or hardlink must not pay
    /// one full control-plane prefix scan per side, and mixing revisions while
    /// classifying the two sides can produce a routing decision that never
    /// existed in the committed configuration.
    pub(crate) fn routed_namespace_primaries_for_paths_fresh<'a>(
        &mut self,
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<Option<NodeId>>> {
        let paths = paths.into_iter().collect::<Vec<_>>();
        let Some(shards) = self.refresh_sifs_metadata_shards()? else {
            return Ok(vec![None; paths.len()]);
        };
        paths
            .into_iter()
            .map(|path| self.routed_namespace_primary_for_path_from_snapshot(path, &shards))
            .collect()
    }

    pub(super) fn is_local_metadata_replica_for_shard(
        &self,
        shard: &DfsMetadataShardConfig,
    ) -> bool {
        (shard.primary_node_id == self.node_id || shard.replica_node_ids.contains(&self.node_id))
            && !self.metadata_lease_omits_shard(&shard.shard_id)
    }

    /// Whether this service answers reads of `path` from its own metadata:
    /// the path's shard is one it replicates, or no shard covers the path.
    pub(crate) fn local_metadata_answers_path_from_snapshot(
        &self,
        path: &str,
        shard_snapshot: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<bool> {
        Ok(shard_snapshot
            .map(|shards| self.routed_namespace_shard_for_path_from_snapshot(path, shards))
            .transpose()?
            .flatten()
            .is_none_or(|shard| self.reads_shard_from_local_metadata(&shard)))
    }

    /// Whether a write to `path` plans against this service's own metadata.
    /// Only a service that reads the path's shard locally does; any other
    /// reads the current object and parent from the shard's authority.
    pub(super) fn plans_write_from_local_metadata(&mut self, path: &str) -> Result<bool> {
        if self.metadata_backend.is_none() && self.transport.delegates_local_namespace_authority() {
            return Ok(self.control_plane.is_none());
        }
        let shards = self.refresh_sifs_metadata_shards()?;
        self.local_metadata_answers_path_from_snapshot(path, shards.as_deref())
    }

    /// Whether this service answers reads of `shard` from its own metadata.
    /// Only the primary and replicas follow the shard's journal; any other
    /// node, and a caller delegating to its Main, reads through the primary.
    pub(crate) fn reads_shard_from_local_metadata(&self, shard: &DfsMetadataShardConfig) -> bool {
        !self.transport.delegates_local_namespace_authority()
            && self.is_local_metadata_replica_for_shard(shard)
    }

    /// Distributed path lookup. A replica that is not the primary asks the
    /// primary before trusting its local hit, because the replica may lag
    /// journal publication after another writer advances the path. A node
    /// outside the shard's replica set answers only from the primary.
    pub(super) fn lookup_sifs_path_distributed_synced(
        &mut self,
        path: &str,
        follow_final: bool,
    ) -> Result<(String, Option<DfsObjectMetadata>)> {
        self.with_metadata_lookup_cache_mut(|service| {
            service
                .lookup_sifs_path_distributed_synced_with_cache(path, follow_final, None)
                .map(|(path, object, _)| (path, object))
        })
    }

    pub(super) fn lookup_sifs_path_distributed_synced_from_snapshot(
        &mut self,
        path: &str,
        follow_final: bool,
        shard_snapshot: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<(String, Option<DfsObjectMetadata>)> {
        self.with_metadata_lookup_cache_mut(|service| {
            service
                .lookup_sifs_path_distributed_synced_with_cache_from_snapshot(
                    path,
                    follow_final,
                    None,
                    shard_snapshot,
                )
                .map(|(path, object, _)| (path, object))
        })
    }

    pub(super) fn lookup_sifs_path_distributed_synced_with_inline_range_from_snapshot(
        &mut self,
        path: &str,
        follow_final: bool,
        offset: u64,
        max_bytes: usize,
        shard_snapshot: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<(String, Option<DfsObjectMetadata>, Option<DfsReadRangeData>)> {
        self.with_metadata_lookup_cache_mut(|service| {
            service.lookup_sifs_path_distributed_synced_with_cache_from_snapshot(
                path,
                follow_final,
                Some((offset, max_bytes)),
                shard_snapshot,
            )
        })
    }

    fn lookup_sifs_path_distributed_synced_with_cache(
        &mut self,
        path: &str,
        follow_final: bool,
        inline_range: Option<(u64, usize)>,
    ) -> Result<(String, Option<DfsObjectMetadata>, Option<DfsReadRangeData>)> {
        let resolved = self.resolve_existing_posix_path_distributed(path, follow_final)?;
        let shard_snapshot = self.refresh_sifs_metadata_shards()?;
        self.lookup_sifs_path_distributed_synced_with_resolved_snapshot(
            path,
            follow_final,
            inline_range,
            resolved,
            shard_snapshot.as_deref(),
        )
    }

    fn lookup_sifs_path_distributed_synced_with_cache_from_snapshot(
        &mut self,
        path: &str,
        follow_final: bool,
        inline_range: Option<(u64, usize)>,
        shard_snapshot: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<(String, Option<DfsObjectMetadata>, Option<DfsReadRangeData>)> {
        let resolved = self.resolve_existing_posix_path_distributed(path, follow_final)?;
        self.lookup_sifs_path_distributed_synced_with_resolved_snapshot(
            path,
            follow_final,
            inline_range,
            resolved,
            shard_snapshot,
        )
    }

    fn lookup_sifs_path_distributed_synced_with_resolved_snapshot(
        &mut self,
        _path: &str,
        _follow_final: bool,
        inline_range: Option<(u64, usize)>,
        resolved: String,
        shard_snapshot: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<(String, Option<DfsObjectMetadata>, Option<DfsReadRangeData>)> {
        let Some(shard) = shard_snapshot
            .map(|shards| self.routed_namespace_shard_for_path_from_snapshot(&resolved, shards))
            .transpose()?
            .flatten()
        else {
            if self.transport.delegates_local_namespace_authority() {
                return Err(DfsPosixError::Dfs(DfsError::Metadata {
                    message: "Main caller lookup has no current metadata shard authority".into(),
                }));
            }
            let object = self.lookup_sifs_path_without_shard_authority(&resolved)?;
            return Ok((resolved, object, None));
        };
        if !self.reads_shard_from_local_metadata(&shard) {
            let (object, range) = self.route_namespace_lookup_to_metadata_primary(
                shard.primary_node_id.clone(),
                &resolved,
                inline_range,
            )?;
            let object = self.record_selected_synced_path(&resolved, object);
            return Ok((resolved, object, range));
        }
        let local_object = self.lookup_sifs_path_speculatively(&resolved)?;
        if shard.primary_node_id != self.node_id {
            match self.route_namespace_lookup_to_metadata_primary(
                shard.primary_node_id.clone(),
                &resolved,
                inline_range,
            ) {
                Ok((object, range)) => {
                    let object = self.record_selected_synced_path(&resolved, object);
                    return Ok((resolved, object, range));
                }
                Err(error) => {
                    if self.replica_redirect_keeps_local_object(&resolved, &error, &local_object)? {
                        let object = self.record_selected_synced_path(&resolved, local_object);
                        return Ok((resolved, object, None));
                    }
                    return Err(error.into());
                }
            }
        }
        if let Some(object) = local_object
            .as_ref()
            .filter(|object| object.kind != DfsObjectKind::Tombstone)
        {
            let object = self.record_selected_synced_path(&resolved, Some(object.clone()));
            return Ok((resolved, object, None));
        }
        let object = self.lookup_sifs_path(&resolved)?;
        Ok((resolved, object, None))
    }

    /// One read-only lookup at the shard primary, optionally carrying an
    /// inline range of the object's content.
    fn route_namespace_lookup_to_metadata_primary(
        &mut self,
        primary_node_id: NodeId,
        path: &str,
        inline_range: Option<(u64, usize)>,
    ) -> std::result::Result<(Option<DfsObjectMetadata>, Option<DfsReadRangeData>), DfsError> {
        if let Some((offset, max_bytes)) = inline_range {
            self.route_namespace_lookup_path_range_to_metadata_primary(
                sifs_file_system_id(),
                primary_node_id,
                path.to_string(),
                offset,
                max_bytes,
                POSIX_READ_NO_BUDGET,
            )
        } else {
            self.route_namespace_lookup_path_to_metadata_primary(
                sifs_file_system_id(),
                primary_node_id,
                path.to_string(),
                POSIX_READ_NO_BUDGET,
            )
            .map(|object| (object, None))
        }
    }

    /// A replica's local read, taken outside the caller's planning predicate
    /// so an unused fallback does not constrain the request.
    fn lookup_sifs_path_speculatively(&self, path: &str) -> Result<Option<DfsObjectMetadata>> {
        let speculative = self.namespace_execution.begin_independent_planning();
        let local = self.lookup_sifs_path(path);
        drop(speculative);
        local
    }

    /// Without shard authority for the path, the node-local namespace answers.
    fn lookup_sifs_path_without_shard_authority(
        &self,
        path: &str,
    ) -> Result<Option<DfsObjectMetadata>> {
        let local_object = self.lookup_sifs_path_speculatively(path)?;
        if let Some(object) = local_object.filter(|object| object.kind != DfsObjectKind::Tombstone)
        {
            return Ok(self.record_selected_synced_path(path, Some(object)));
        }
        self.lookup_sifs_path(path)
    }

    /// An uncorroborated redirect from the primary is honored only by a node
    /// that is still a current replica and holds a live local object. The
    /// response was discarded, so membership is refreshed again and no
    /// response-derived state is used; missing or tombstoned local state must
    /// surface the integrity error rather than becoming NotFound.
    fn replica_redirect_keeps_local_object(
        &mut self,
        path: &str,
        error: &DfsError,
        local_object: &Option<DfsObjectMetadata>,
    ) -> Result<bool> {
        if !namespace_lookup_error_is_uncorroborated_redirect(error)
            || !local_object
                .as_ref()
                .is_some_and(|object| object.kind != DfsObjectKind::Tombstone)
        {
            return Ok(false);
        }
        let current_shard = self.select_sifs_metadata_shard_for_path_fresh(path)?;
        Ok(current_shard
            .as_ref()
            .is_some_and(|current| self.is_local_metadata_replica_for_shard(current)))
    }

    /// Fetch one exact normalized namespace path from its current metadata
    /// authority without applying POSIX symbolic- or hard-link resolution.
    ///
    /// Capability-style callers use this as the primitive for an `openat2`
    /// `RESOLVE_NO_SYMLINKS` walk. Keeping the freshness/routing behavior here
    /// prevents those callers from falling back to a stale local mirror merely
    /// to avoid the ordinary path resolver.
    pub(super) fn lookup_sifs_path_direct_distributed_synced(
        &mut self,
        path: &str,
    ) -> Result<Option<DfsObjectMetadata>> {
        let shard_snapshot = self.refresh_sifs_metadata_shards()?;
        self.lookup_sifs_path_direct_distributed_synced_from_snapshot(
            path,
            shard_snapshot.as_deref(),
        )
    }

    /// Fetch the components of one path walk that only their shard authority
    /// can answer, one batched lookup per shard instead of one routed lookup
    /// per component. Answers are retained for the active lookup-cache scope
    /// and consumed by the exact-path lookup, which still records each
    /// component the walk actually selects. The final component is included
    /// even when the walk does not follow it, because its caller selects that
    /// exact entry next. This is purely an optimization:
    /// without a scope, with dot components, or when a batch fails, the walk
    /// routes its components individually and reports their errors itself.
    pub(super) fn prefetch_routed_walk_components(
        &mut self,
        components: &[String],
        shard_snapshot: Option<&[DfsMetadataShardConfig]>,
    ) {
        let Some(shards) = shard_snapshot else {
            return;
        };
        if !self.metadata_lookup_cache_is_active()
            || components
                .iter()
                .any(|component| matches!(component.as_str(), "." | ".."))
        {
            return;
        }
        let mut by_shard = std::collections::BTreeMap::<String, (NodeId, Vec<String>)>::new();
        let mut candidate = "/".to_string();
        for component in components {
            candidate = crate::posix_path::join_posix_path(&candidate, component);
            if self.cached_routed_lookup(&candidate).is_some() {
                continue;
            }
            let Ok(Some(shard)) =
                self.routed_namespace_shard_for_path_from_snapshot(&candidate, shards)
            else {
                continue;
            };
            if self.reads_shard_from_local_metadata(&shard) {
                continue;
            }
            by_shard
                .entry(shard.shard_id)
                .or_insert_with(|| (shard.primary_node_id, Vec::new()))
                .1
                .push(candidate.clone());
        }
        let file_system_id = sifs_file_system_id();
        for (_, (primary_node_id, paths)) in by_shard {
            if paths.len() < 2 {
                continue;
            }
            let Ok(objects) = self.route_namespace_lookup_paths_to_metadata_primary(
                file_system_id.clone(),
                primary_node_id,
                paths.clone(),
                POSIX_READ_NO_BUDGET,
            ) else {
                continue;
            };
            // The reply also carries hardlink-target routing hints; only a
            // record at a requested path answers that path, and a requested
            // path without one is absent at its authority.
            let mut found = std::collections::BTreeMap::new();
            for object in objects {
                if object.file_system_id == file_system_id {
                    found
                        .entry(crate::namespace::metadata_path(&object.path))
                        .or_insert(object);
                }
            }
            for path in paths {
                let object = found.remove(&crate::namespace::metadata_path(&path));
                self.remember_routed_lookup(&path, &object);
            }
        }
    }

    /// Record only the lookup result used by the caller. A speculative local
    /// fallback does not replace the original predicate of a previous read.
    pub(super) fn record_selected_synced_path(
        &self,
        path: &str,
        object: Option<DfsObjectMetadata>,
    ) -> Option<DfsObjectMetadata> {
        let fs = sifs_file_system_id();
        self.namespace_execution
            .observe_path(&fs, path, object.as_ref());
        if self.metadata_lookup_cache_is_active() {
            if let Ok(mut cache) = self.metadata_lookup_cache.lock() {
                cache.insert((fs, crate::namespace::metadata_path(path)), object.clone());
            }
        }
        object
    }

    /// Exact-path variant that reuses a caller's request-scoped topology.
    ///
    /// No-link capability walks call this once per component. Keeping the
    /// snapshot outside the component loop avoids repeated cluster-KV catalog
    /// reads and ensures the whole walk uses one routing generation.
    pub(super) fn lookup_sifs_path_direct_distributed_synced_from_snapshot(
        &mut self,
        path: &str,
        shard_snapshot: Option<&[DfsMetadataShardConfig]>,
    ) -> Result<Option<DfsObjectMetadata>> {
        let path = normalize_posix_path(path)?;
        let Some(shard) = shard_snapshot
            .map(|shards| self.routed_namespace_shard_for_path_from_snapshot(&path, shards))
            .transpose()?
            .flatten()
        else {
            if self.transport.delegates_local_namespace_authority() {
                return Err(DfsPosixError::Dfs(DfsError::Metadata {
                    message: "Main caller lookup has no current metadata shard authority".into(),
                }));
            }
            return self.lookup_sifs_path_without_shard_authority(&path);
        };
        if !self.reads_shard_from_local_metadata(&shard) {
            // One request resolves, validates its parent and selects its
            // target from the same authority observation instead of routing
            // each step again. The observation remains a planning predicate:
            // the authority re-checks it when it admits the mutation.
            if let Some(object) = self.cached_routed_lookup(&path) {
                return Ok(self.record_selected_synced_path(&path, object));
            }
            let (object, _) = self.route_namespace_lookup_to_metadata_primary(
                shard.primary_node_id.clone(),
                &path,
                None,
            )?;
            self.remember_routed_lookup(&path, &object);
            return Ok(self.record_selected_synced_path(&path, object));
        }
        let local_object = self.lookup_sifs_path_speculatively(&path)?;
        if shard.primary_node_id != self.node_id {
            match self.route_namespace_lookup_to_metadata_primary(
                shard.primary_node_id.clone(),
                &path,
                None,
            ) {
                Ok((object, _)) => return Ok(self.record_selected_synced_path(&path, object)),
                Err(error) => {
                    if self.replica_redirect_keeps_local_object(&path, &error, &local_object)? {
                        return Ok(self.record_selected_synced_path(&path, local_object));
                    }
                    return Err(error.into());
                }
            }
        }
        if let Some(object) = local_object.filter(|object| object.kind != DfsObjectKind::Tombstone)
        {
            return Ok(self.record_selected_synced_path(&path, Some(object)));
        }
        self.lookup_sifs_path(&path)
    }

    /// Routes a namespace mutation to the shard primary, blocks for the
    /// response, and maps a structured rejection back to the same
    /// `DfsPosixError` a local execution would have produced. On success the
    /// response journal batches are already replayed locally.
    ///
    /// The call keeps one operation id. A node routing on a stale shard view
    /// can address a former primary: its refusal, like an unknown outcome or
    /// an undelivered request, makes the caller wait for its own projection
    /// of the shard's record to change and send the same request to the
    /// primary that record names. Only the caller's budget bounds the wait.
    pub(crate) fn route_namespace_operation(
        &mut self,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
    ) -> Result<()> {
        let operation_id = self.next_request_id();
        self.route_namespace_operation_with_request_id(operation_id, primary_node_id, operation)
    }

    pub(crate) fn route_namespace_operation_with_result(
        &mut self,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
    ) -> Result<Option<DfsPosixCoordinationResult>> {
        let operation_id = self.next_request_id();
        self.route_namespace_operation_with_request_id_and_result(
            operation_id,
            primary_node_id,
            operation,
        )
    }

    pub(crate) fn route_namespace_operation_with_request_id(
        &mut self,
        operation_id: String,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
    ) -> Result<()> {
        self.route_namespace_operation_with_request_id_and_result(
            operation_id,
            primary_node_id,
            operation,
        )
        .map(drop)
    }

    pub(crate) fn route_namespace_operation_with_request_id_and_result(
        &mut self,
        operation_id: String,
        initial: impl Into<crate::service_record_follow::DfsInitialNamespaceRoute>,
        operation: DfsNamespaceOperation,
    ) -> Result<Option<DfsPosixCoordinationResult>> {
        let file_system_id = sifs_file_system_id();
        let replay = !matches!(operation, DfsNamespaceOperation::WriteFile { .. });
        // A stable request id makes every re-send exact: the primary answers
        // it from durable admission, at whichever node the record names.
        let followed = self
            .route_namespace_following_record(
                &operation_id,
                &file_system_id,
                initial,
                &operation,
                DFS_NO_CALLER_BUDGET,
                replay,
                replay,
            )
            .map_err(DfsPosixError::Dfs)?;
        let mut routed = match followed {
            DfsFollowedNamespaceRoute::Settled(routed) => routed,
            DfsFollowedNamespaceRoute::LocalAuthority => {
                // Authority moved to this node; execute locally.
                let result = self
                    .execute_routed_namespace_operation_locally(Some(&operation_id), &operation)?;
                let answers = self.namespace_answer_entries(&operation);
                self.namespace_execution.record_answers(answers);
                return Ok(result);
            }
        };
        match routed.result {
            DfsNamespaceResult::Applied => {
                self.namespace_execution
                    .record_answers(std::mem::take(&mut routed.answer_entries));
                validate_cross_shard_adoption_receipt(
                    &operation,
                    routed.posix_coordination_result.as_ref(),
                )?;
                validate_cross_shard_adoption_source_pin_set(
                    &operation,
                    self.metadata_backend.as_deref(),
                )?;
                Ok(routed.posix_coordination_result)
            }
            DfsNamespaceResult::Rejected {
                reason,
                posix_error,
                ..
            } => Err(posix_error_for_namespace_rejection(reason, posix_error)),
        }
    }

    /// Run a call whose shard record now names this node under the call's
    /// own durable admission, as the primary serves any request: an attempt
    /// an earlier primary applied, or prepared on the write set this node
    /// belongs to, is answered from that request's rows rather than run a
    /// second time. Operations without durable admission keep their own
    /// repeat rule and run directly.
    fn execute_routed_namespace_operation_locally(
        &mut self,
        operation_id: Option<&str>,
        operation: &DfsNamespaceOperation,
    ) -> Result<Option<DfsPosixCoordinationResult>> {
        if let (Some(id), DfsNamespaceOperation::WriteFile { .. }) = (operation_id, operation) {
            return self.local_browser_write_reply(id.to_owned(), operation.clone());
        }
        if let Some(operation_id) = operation_id.filter(|_| {
            crate::service_routed_namespace::namespace_operation_uses_durable_request_admission(
                operation,
            )
        }) {
            let (result, coordination) = self.execute_local_primary_namespace_reply(
                sifs_file_system_id(),
                operation_id.to_owned(),
                operation.clone(),
            )?;
            return match result {
                DfsNamespaceResult::Applied => Ok(coordination),
                DfsNamespaceResult::Rejected {
                    reason,
                    posix_error,
                    ..
                } => Err(posix_error_for_namespace_rejection(reason, posix_error)),
            };
        }
        self.execute_posix_coordination_operation_local(operation)
    }

    /// Route one bounded namespace-job step under one operation id. Starting
    /// a job is answered from its request row on a repeat, and resuming one
    /// only advances the durable job it names, so the same request is sent
    /// again like any other mutation.
    pub(super) fn route_namespace_job_operation(
        &mut self,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
    ) -> Result<DfsNamespaceJobRecord> {
        let file_system_id = sifs_file_system_id();
        let operation_id = self.next_request_id();
        let followed = self
            .route_namespace_following_record(
                &operation_id,
                &file_system_id,
                primary_node_id,
                &operation,
                DFS_NO_CALLER_BUDGET,
                true,
                true,
            )
            .map_err(DfsPosixError::Dfs)?;
        let routed = match followed {
            DfsFollowedNamespaceRoute::Settled(routed) => routed,
            // Authority moved to this node, which runs the step itself:
            // starting a job under the call's admission, resuming one by its
            // durable job.
            DfsFollowedNamespaceRoute::LocalAuthority => {
                return match &operation {
                    DfsNamespaceOperation::RenameDirectoryBounded { .. } => match self
                        .execute_routed_namespace_operation_locally(
                            Some(&operation_id),
                            &operation,
                        )? {
                        Some(DfsPosixCoordinationResult::NamespaceJob(job)) => Ok(job),
                        _ => Err(DfsPosixError::Dfs(DfsError::Distributed {
                            message: "bounded namespace job omitted its typed receipt".to_string(),
                        })),
                    },
                    DfsNamespaceOperation::ResumeNamespaceJobBounded {
                        job_id, max_steps, ..
                    } => self.posix_resume_namespace_job_bounded(
                        job_id,
                        usize::try_from(*max_steps).unwrap_or(usize::MAX),
                    ),
                    _ => Err(DfsPosixError::Dfs(DfsError::Distributed {
                        message: "namespace job route carried another operation".to_string(),
                    })),
                };
            }
        };
        match routed.result.clone() {
            DfsNamespaceResult::Applied => match routed.posix_coordination_result {
                Some(DfsPosixCoordinationResult::NamespaceJob(job)) => Ok(job),
                _ => Err(DfsPosixError::Dfs(DfsError::Distributed {
                    message: "bounded namespace job response omitted its typed receipt".to_string(),
                })),
            },
            DfsNamespaceResult::Rejected {
                reason,
                posix_error,
                ..
            } => Err(posix_error_for_namespace_rejection(reason, posix_error)),
        }
    }

    /// Route one mutation whose reply this caller does not replay into local
    /// metadata. It keeps one operation id like every other mutation: the
    /// primary answers a repeat from the request row it recorded.
    pub(super) fn route_namespace_operation_without_local_replay(
        &mut self,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
    ) -> Result<()> {
        let file_system_id = sifs_file_system_id();
        let operation_id = self.next_request_id();
        let followed = self
            .route_namespace_following_record(
                &operation_id,
                &file_system_id,
                primary_node_id,
                &operation,
                DFS_NO_CALLER_BUDGET,
                false,
                false,
            )
            .map_err(DfsPosixError::Dfs)?;
        match followed {
            DfsFollowedNamespaceRoute::LocalAuthority => self
                .execute_routed_namespace_operation_locally(Some(&operation_id), &operation)
                .map(drop),
            DfsFollowedNamespaceRoute::Settled(routed) => match routed.result {
                DfsNamespaceResult::Applied => Ok(()),
                DfsNamespaceResult::Rejected {
                    reason,
                    posix_error,
                    ..
                } => Err(posix_error_for_namespace_rejection(reason, posix_error)),
            },
        }
    }

    /// Executes a routed namespace operation on the namespace authority.
    /// Callers have already validated shard primaryship; dispatching to the
    /// `_local` variants keeps execution from re-routing.
    pub(crate) fn execute_namespace_operation_local(
        &mut self,
        operation: &DfsNamespaceOperation,
    ) -> Result<()> {
        self.execute_namespace_operation_local_with_placement(operation, None)
    }

    pub(crate) fn execute_namespace_operation_local_with_placement(
        &mut self,
        operation: &DfsNamespaceOperation,
        placement: Option<crate::placement::AdmittedPlacement>,
    ) -> Result<()> {
        let _source_scope = match operation {
            DfsNamespaceOperation::AdoptObjectAtPath {
                source_offer: Some(source_offer),
                ..
            } => Some(self.source_adoption.install(source_offer.clone())),
            DfsNamespaceOperation::AdoptObjectAtPath {
                source: Some(source),
                ..
            } => Some(self.source_adoption.install_reservation((**source).clone())),
            _ => None,
        };
        if let DfsNamespaceOperation::ContentReference { request } = operation {
            return self
                .apply_content_reference_local(request)
                .map_err(DfsPosixError::from);
        }
        match operation {
            DfsNamespaceOperation::Unlink { path }
            | DfsNamespaceOperation::ConditionalUnlink { path, .. } => {
                if self.resume_or_replay_cross_shard_mutation_for_active_request(
                    &sifs_file_system_id(),
                    path,
                    None,
                    &[
                        DfsNamespaceJobKind::HardlinkAliasMutationAcrossShardPrimaries,
                        DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries,
                    ],
                )? {
                    return Ok(());
                }
            }
            DfsNamespaceOperation::Rename { from, to }
            | DfsNamespaceOperation::ConditionalRename { from, to, .. }
                if self.resume_or_replay_cross_shard_mutation_for_active_request(
                    &sifs_file_system_id(),
                    from,
                    Some(to),
                    &[
                        DfsNamespaceJobKind::HardlinkAliasMutationAcrossShardPrimaries,
                        DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries,
                        DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries,
                    ],
                )? =>
            {
                return Ok(());
            }
            // A request that waited for its job answers from that job.
            DfsNamespaceOperation::Hardlink {
                existing_path,
                link_path,
            } if self.resume_or_replay_cross_shard_mutation_for_active_request(
                &sifs_file_system_id(),
                existing_path,
                Some(link_path),
                &[DfsNamespaceJobKind::HardlinkAcrossShardPrimaries],
            )? =>
            {
                return Ok(());
            }
            _ => {}
        }
        match operation {
            DfsNamespaceOperation::Rename { from, to }
            | DfsNamespaceOperation::ConditionalRename { from, to, .. } => {
                if self.resume_running_cross_shard_namespace_job_for_paths(
                    &sifs_file_system_id(),
                    from,
                    to,
                    &[
                        DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries,
                        DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries,
                    ],
                )? {
                    return Ok(());
                }
            }
            DfsNamespaceOperation::Hardlink {
                existing_path,
                link_path,
            } if self.resume_running_cross_shard_namespace_job_for_paths(
                &sifs_file_system_id(),
                existing_path,
                link_path,
                &[DfsNamespaceJobKind::HardlinkAcrossShardPrimaries],
            )? =>
            {
                return Ok(());
            }
            _ => {}
        }
        // These authenticated phase commands are the only operations allowed
        // through the exact target fence they own. Ordinary lookup and
        // mutation traffic still reaches the guard below and returns Busy.
        match operation {
            DfsNamespaceOperation::ParentCountParticipant { coordinator_job, participant, action } => {
                return self.execute_parent_count_participant(coordinator_job, participant, action).map(drop);
            }
            DfsNamespaceOperation::InstallHardlinkTargetFence { fence, source_path } => {
                return self.install_hardlink_target_fence_local(fence, source_path);
            }
            DfsNamespaceOperation::ReleaseDirectoryMoveDestination { reservation } => {
                return Ok(self.release_directory_move_destination_local(reservation)?);
            }
            DfsNamespaceOperation::CommitHardlinkTargetFence {
                fence_job_id,
                source_path,
                target_path,
                expected_target,
                committed_target,
            } => {
                return self.commit_hardlink_target_fence_local(
                    fence_job_id,
                    source_path,
                    target_path,
                    expected_target,
                    committed_target,
                );
            }
            _ => {}
        }
        // Mutations must not interleave with an in-flight cross-shard move of
        // the same path; the coordinator releases the lock when the move
        // completes or aborts.
        // A lookup is refused only at or under a moving path; a directory
        // that merely contains a moving entry answers it.
        let lookup = matches!(
            operation,
            DfsNamespaceOperation::LookupPath { .. } | DfsNamespaceOperation::LookupPaths { .. }
        );
        for path in operation.involved_paths() {
            if let Some(normalized) = normalized_posix_path_key(path) {
                if lookup {
                    self.ensure_lookup_path_not_in_cross_shard_flight(
                        &sifs_file_system_id(),
                        &normalized,
                    )?;
                } else {
                    self.ensure_path_not_in_cross_shard_flight(
                        &sifs_file_system_id(),
                        &normalized,
                    )?;
                }
            }
        }
        match operation {
            DfsNamespaceOperation::Mkdir { path } => self.posix_mkdir_local(path).map(drop),
            DfsNamespaceOperation::MkdirWithAttrs { path, attrs } => self
                .posix_mkdir_local_with_create_attrs(path, *attrs)
                .map(drop),
            DfsNamespaceOperation::MkdirAtNoLinks {
                path,
                expected_parent_object_id,
                expected_parent_version,
            } => self
                .posix_mkdir_at_no_links_local(
                    path,
                    expected_parent_object_id,
                    expected_parent_version,
                )
                .map(drop),
            DfsNamespaceOperation::MkdirAtNoLinksWithAttrs(command) => self
                .posix_mkdir_at_no_links_local_with_attrs(
                    &command.path,
                    &command.expected_parent_object_id,
                    &command.expected_parent_version,
                    command.attrs,
                )
                .map(drop),
            DfsNamespaceOperation::MkdirAll { path } => self.posix_mkdir_all_local(path),
            DfsNamespaceOperation::Rmdir { path } => self.posix_rmdir_local(path).map(drop),
            DfsNamespaceOperation::ConditionalRmdir { path, expected } => self
                .posix_rmdir_local_if_generation(path, expected)
                .map(drop),
            DfsNamespaceOperation::Unlink { path } => self.posix_unlink_local(path).map(drop),
            DfsNamespaceOperation::ConditionalUnlink { path, expected } => self
                .posix_unlink_local_if_generation(path, expected)
                .map(drop),
            DfsNamespaceOperation::Rename { from, to } => {
                self.posix_rename_local(from, to).map(drop)
            }
            DfsNamespaceOperation::ConditionalRename {
                from,
                to,
                expected_source,
                expected_destination,
            } => self
                .posix_rename_local_if_generation(from, to, expected_source, expected_destination)
                .map(drop),
            DfsNamespaceOperation::RenameSingleNamespaceAtomic {
                from,
                to,
                expected_shard_id,
                expected_shard_epoch,
            } => self
                .posix_rename_single_namespace_atomic_local(
                    from,
                    to,
                    Some((expected_shard_id, *expected_shard_epoch)),
                )
                .map(drop),
            DfsNamespaceOperation::Hardlink {
                existing_path,
                link_path,
            } => self
                .posix_hardlink_local(existing_path, link_path)
                .map(drop),
            DfsNamespaceOperation::InstallHardlinkTargetFence { .. }
            | DfsNamespaceOperation::ParentCountParticipant { .. }
            | DfsNamespaceOperation::ReleaseDirectoryMoveDestination { .. }
            | DfsNamespaceOperation::CommitHardlinkTargetFence { .. } => {
                unreachable!("hardlink target fence phases return before generic path guards")
            }
            DfsNamespaceOperation::SetMode { path, mode } => {
                self.posix_set_mode_local(path, *mode).map(drop)
            }
            DfsNamespaceOperation::SetOwner { path, uid, gid } => {
                self.posix_set_owner_local(path, *uid, *gid).map(drop)
            }
            DfsNamespaceOperation::SetSymlinkOwner { path, uid, gid } => self
                .posix_set_symlink_owner_local(path, *uid, *gid)
                .map(drop),
            DfsNamespaceOperation::SetTimes {
                path,
                accessed_at_unix_nanos,
                modified_at_unix_nanos,
                follow_symlink,
            } => {
                if *follow_symlink {
                    self.posix_set_times_local(
                        path,
                        *accessed_at_unix_nanos,
                        *modified_at_unix_nanos,
                    )
                    .map(drop)
                } else {
                    self.posix_set_symlink_times_local(
                        path,
                        *accessed_at_unix_nanos,
                        *modified_at_unix_nanos,
                    )
                    .map(drop)
                }
            }
            DfsNamespaceOperation::RecordAccess { path, object_id } => {
                self.record_posix_access_local(object_id, path)
            }
            DfsNamespaceOperation::TouchDirectoryModified { path } => {
                self.touch_directory_modified(path)
            }
            DfsNamespaceOperation::ClearDirRecursive { path } => {
                self.posix_clear_dir_recursive_local(path)
            }
            DfsNamespaceOperation::MetadataQuery { .. }
            | DfsNamespaceOperation::LookupPath { .. }
            | DfsNamespaceOperation::LookupPaths { .. } => Ok(()),
            DfsNamespaceOperation::ContentReference { .. } => {
                unreachable!("history handled before path guards")
            }
            DfsNamespaceOperation::CommitLocalEventualBatch { .. } => {
                Err(DfsPosixError::Dfs(DfsError::Distributed {
                    message: "local-eventual batches require authenticated routed handling"
                        .to_string(),
                }))
            }
            DfsNamespaceOperation::ReconcilePlacement {
                job_id,
                path,
                object_id,
                expected_version,
                object_policy,
                replication_policy,
                desired_replica_node_ids,
            } => match placement {
                Some(cut) => match cut.job? {
                    Some((job, config)) => self.apply_admitted_placement(
                        &job,
                        &config,
                        path,
                        object_id,
                        expected_version,
                        object_policy.clone(),
                        replication_policy.clone(),
                        desired_replica_node_ids,
                    ),
                    None => Ok(()),
                },
                None => self.reconcile_object_placement_local(
                    job_id,
                    path,
                    object_id,
                    expected_version,
                    object_policy.clone(),
                    replication_policy.clone(),
                    desired_replica_node_ids,
                ),
            }
            .map_err(DfsPosixError::from),
            DfsNamespaceOperation::WriteFile { .. }
            | DfsNamespaceOperation::BeginContentCopy { .. }
            | DfsNamespaceOperation::AbortPendingWrite { .. }
            | DfsNamespaceOperation::PollNamespaceChanges { .. }
            | DfsNamespaceOperation::AdvisoryLock { .. }
            | DfsNamespaceOperation::FileSync { .. }
            | DfsNamespaceOperation::DirectorySync { .. }
            | DfsNamespaceOperation::RenameDirectoryBounded { .. }
            | DfsNamespaceOperation::ResumeNamespaceJobBounded { .. }
            | DfsNamespaceOperation::FinalizeObjectFamilyAdoption { .. }
            | DfsNamespaceOperation::VerifyObjectFamilyAdoption { .. } => {
                Err(DfsPosixError::Dfs(DfsError::Distributed {
                    message: "POSIX coordination operation bypassed its typed executor".to_string(),
                }))
            }
            DfsNamespaceOperation::AdoptObjectAtPath {
                source_offer: _,
                source: _,
                object,
                source_path,
                pin_transfer_id,
                versions,
                version_pins,
                version_pin_set_fingerprint,
                receipts,
                intents,
                intent_receipts,
                intent_receipt_retention,
                content_reference_outcomes,
                content_reference_outcome_retention,
                advisory_lock_state,
            } => self
                .adopt_object_at_path_local(
                    object,
                    source_path,
                    pin_transfer_id.as_deref(),
                    versions,
                    version_pins,
                    version_pin_set_fingerprint.as_deref(),
                    receipts,
                    intents,
                    intent_receipts,
                    intent_receipt_retention,
                    content_reference_outcomes,
                    content_reference_outcome_retention.as_ref(),
                    advisory_lock_state.as_ref(),
                )
                .map(drop),
            DfsNamespaceOperation::AdoptHardlinkAlias {
                alias,
                source_path: _,
            } => self.adopt_hardlink_alias_local(alias),
        }
    }

    /// Local namespace mutations must not interleave with an in-flight
    /// cross-shard move of the same resolved path (the move's saga may be
    /// suspended awaiting recovery, with its lock still held), nor land in
    /// the destination subtree a cross-shard directory move reserves.
    pub(super) fn ensure_resolved_path_not_in_cross_shard_flight(
        &mut self,
        path: &str,
    ) -> Result<()> {
        self.ensure_path_not_in_cross_shard_flight(&sifs_file_system_id(), path)?;
        self.ensure_path_not_reserved_by_directory_move(&sifs_file_system_id(), path)?;
        Ok(())
    }

    /// The stat a namespace mutation answers its caller with at `path`: what
    /// the mutation left there as its primary answered it (see
    /// [`crate::DfsNamespaceAnswerEntry`]). The change's answer is final, so
    /// nothing is read after it. An answer that follows a final symlink the
    /// primary does not hold the target of reports the link.
    pub(super) fn stat_routed_namespace_result(
        &mut self,
        path: &str,
        follow: bool,
    ) -> Result<DfsStat> {
        let answer = self.namespace_answer_at(path, follow)?;
        let target = match answer.entry.kind {
            DfsObjectKind::Tombstone => {
                return Err(DfsPosixError::NotFound {
                    path: path.to_string(),
                });
            }
            DfsObjectKind::Hardlink => match answer.resolved {
                Some(target) => target,
                None => self.resolve_hardlink_target(&answer.entry)?,
            },
            DfsObjectKind::Symlink if follow => answer.resolved.unwrap_or(answer.entry),
            _ => answer.entry,
        };
        let count = super::stat::maintained_link_count(&target)?;
        super::stat::stat_from_projection(self, target, path, count)
    }

    /// The tombstone stat a routed unlink or rmdir answers its caller with:
    /// the entry the change left at `path` as its primary answered it.
    pub(super) fn stat_replayed_tombstone_synced(&mut self, path: &str) -> Result<DfsStat> {
        let answer = self.namespace_answer_at(path, false)?;
        self.stat_object(&answer.entry)
    }

    /// What this operation's mutations left at `path`: the answer a primary
    /// gave, else this node's own record where it is the primary of `path`.
    fn namespace_answer_at(
        &mut self,
        path: &str,
        follow: bool,
    ) -> Result<crate::DfsNamespaceAnswerEntry> {
        let path = normalize_posix_path(path)?;
        if let Some(answer) = self.namespace_execution.answer(&path) {
            return Ok(self.with_held_link_target(answer));
        }
        let file_system_id = sifs_file_system_id();
        self.local_namespace_answer(&file_system_id, &path, follow)
            .ok_or_else(|| {
                DfsPosixError::Dfs(DfsError::Metadata {
                    message: format!(
                        "the namespace change at {path} was answered without its entry"
                    ),
                })
            })
    }

    /// What an applied mutation left at each path its requester answers at
    /// (see [`crate::DfsNamespaceAnswerEntry`]): what this operation's own
    /// steps answered, else this node's own record where it is the primary
    /// of the path's shard. A path neither covers is left out.
    pub(crate) fn namespace_answer_entries(
        &mut self,
        operation: &DfsNamespaceOperation,
    ) -> Vec<crate::DfsNamespaceAnswerEntry> {
        let file_system_id = sifs_file_system_id();
        let mut entries = Vec::new();
        for (path, follow) in namespace_operation_answer_paths(operation) {
            let Some(path) = normalized_posix_path_key(path) else {
                continue;
            };
            if let Some(answer) = self.namespace_execution.answer(&path) {
                entries.push(self.with_held_link_target(answer));
            } else if let Some(answer) = self.local_namespace_answer(&file_system_id, &path, follow)
            {
                entries.push(answer);
            }
        }
        entries
    }

    /// `answer` with the canonical inode of its hardlink entry: as this node
    /// holds it now, where it does, else as this operation's own change to
    /// that inode left it. A change answered from an entry adopted elsewhere
    /// reports the inode's current link count.
    fn with_held_link_target(
        &self,
        mut answer: crate::DfsNamespaceAnswerEntry,
    ) -> crate::DfsNamespaceAnswerEntry {
        if answer.entry.kind != DfsObjectKind::Hardlink {
            return answer;
        }
        if let Ok(target) = self.resolve_hardlink_target(&answer.entry) {
            answer.resolved = Some(target);
        } else if let Some(target) = answer
            .entry
            .link_target_object_id
            .as_ref()
            .and_then(|target| self.namespace_execution.answer_for_object(target))
        {
            answer.resolved = Some(target.entry);
        }
        answer
    }

    /// What this node's own record holds at the normalized `path`, where
    /// this node is the primary of its shard: the entry, with parent links
    /// resolved as a change resolves them, and what a stat of it reports.
    fn local_namespace_answer(
        &mut self,
        file_system_id: &crate::DfsFileSystemId,
        path: &str,
        follow: bool,
    ) -> Option<crate::DfsNamespaceAnswerEntry> {
        if self.transport.delegates_local_namespace_authority() {
            return None;
        }
        if self.control_plane.is_some() {
            let shards = self
                .metadata_shard_config_snapshot(file_system_id)
                .ok()
                .flatten()?;
            let shard = crate::select_metadata_shard_config_for_path_strict_default_sifs_split(
                file_system_id,
                &shards,
                path,
            )
            .ok()
            .flatten()?;
            if shard.primary_node_id != self.node_id {
                return None;
            }
        }
        let canonical = |service: &Self, object: DfsObjectMetadata| match object.kind {
            DfsObjectKind::Hardlink => service.resolve_hardlink_target(&object).ok(),
            _ => Some(object),
        };
        let entry_path = self.resolve_posix_path(path, false).ok()?;
        let entry = match self
            .pinned_namespace_object_for_path(file_system_id, &entry_path)
            .ok()
            .flatten()
        {
            Some(entry) => entry,
            None => self.lookup_sifs_path(&entry_path).ok().flatten()?,
        };
        let resolved = match entry.kind {
            DfsObjectKind::Hardlink => canonical(self, entry.clone()),
            DfsObjectKind::Symlink if follow => self
                .resolve_posix_path(path, true)
                .ok()
                .and_then(|target| {
                    self.pinned_namespace_object_for_path(file_system_id, &target)
                        .ok()
                        .flatten()
                })
                .filter(|target| target.kind != DfsObjectKind::Tombstone)
                .and_then(|target| canonical(self, target)),
            _ => None,
        };
        Some(crate::DfsNamespaceAnswerEntry {
            path: path.to_string(),
            entry,
            resolved,
        })
    }

    /// Touches the parent directory mtime when this node is the metadata
    /// authority for the parent's shard; foreign-shard parents are journaled
    /// by their own primaries.
    pub(super) fn touch_parent_directory_if_local_primary(&mut self, path: &str) -> Result<()> {
        let Some(parent) = parent_posix_path(path) else {
            return Ok(());
        };
        if self.routed_namespace_primary_for_path(&parent)?.is_some() {
            return Ok(());
        }
        self.touch_directory_modified(&parent)
    }
}

fn default_sifs_split_shard_for_path(path: &str) -> Option<(&'static str, &'static str)> {
    if posix_path_is_at_or_under_prefix(path, SIFS_SERVICES_PATH) {
        Some(("services", SIFS_SERVICES_PATH))
    } else if posix_path_is_at_or_under_prefix(path, SIFS_USERS_PATH) {
        Some(("users", SIFS_USERS_PATH))
    } else {
        None
    }
}

/// A lookup its target refused for its authority while this requester's own
/// projection names no other primary to ask.
fn namespace_lookup_error_is_uncorroborated_redirect(error: &DfsError) -> bool {
    crate::service_routed_namespace::is_namespace_lookup_redirect_without_newer_record(error)
        || matches!(
            error,
            DfsError::Distributed { message }
                if message.starts_with("routed namespace authority redirect is uncorroborated:")
        )
}

pub(super) fn validate_cross_shard_adoption_receipt(
    operation: &DfsNamespaceOperation,
    result: Option<&DfsPosixCoordinationResult>,
) -> Result<()> {
    if let DfsNamespaceOperation::FinalizeObjectFamilyAdoption {
        object_id,
        pin_transfer_id,
        ..
    } = operation
    {
        if matches!(
            result,
            Some(DfsPosixCoordinationResult::ObjectFamilyAdoptionFinalized {
                object_id: finalized_object_id,
                pin_transfer_id: finalized_transfer_id,
                durable_through_sequence,
            }) if finalized_object_id == object_id
                && finalized_transfer_id == pin_transfer_id
                && *durable_through_sequence > 0
        ) {
            return Ok(());
        }
        return Err(DfsPosixError::Dfs(DfsError::Distributed {
            message: format!(
                "destination did not return a quorum-durable pin-transfer finalization receipt for {object_id}"
            ),
        }));
    }
    if let DfsNamespaceOperation::AdoptObjectAtPath {
        object,
        version_pins,
        version_pin_set_fingerprint: Some(expected_pin_fingerprint),
        pin_transfer_id,
        advisory_lock_state,
        content_reference_outcomes,
        content_reference_outcome_retention,
        ..
    } = operation
    {
        let canonical_pin_fingerprint =
            crate::protocol::cross_shard_version_pin_set_fingerprint(object, version_pins)
                .map_err(DfsPosixError::from)?;
        if &canonical_pin_fingerprint != expected_pin_fingerprint {
            return Err(DfsPosixError::Dfs(DfsError::Distributed {
                message: format!(
                    "cross-shard adoption of {} carried a non-canonical durable version-pin fingerprint",
                    object.object_id
                ),
            }));
        }
        let expected_lock_fingerprint = advisory_lock_state
            .as_ref()
            .map(|source_state| {
                crate::advisory_lock::prepare_advisory_lock_state_for_migration(source_state)
                    .map(|(_, fingerprint)| fingerprint)
                    .map_err(|source| {
                        DfsPosixError::Dfs(DfsError::Serialization {
                            message: format!(
                                "encode advisory-lock migration receipt for {}: {source}",
                                object.object_id
                            ),
                        })
                    })
            })
            .transpose()?;
        let expected_outcome_fingerprint =
            crate::protocol::content_reference_outcome_family_fingerprint(
                object,
                content_reference_outcomes,
                content_reference_outcome_retention.as_ref(),
            )
            .map_err(DfsPosixError::from)?;
        if let Some(DfsPosixCoordinationResult::ObjectFamilyAdoption {
            object_id,
            target_version,
            pin_transfer_id: acknowledged_transfer_id,
            version_pin_set_fingerprint,
            advisory_lock_state_fingerprint,
            content_reference_outcome_fingerprint,
            durable_through_sequence,
            ..
        }) = result
        {
            if object_id == &object.object_id
                && target_version == &object.version
                && pin_transfer_id.as_ref() == Some(acknowledged_transfer_id)
                && version_pin_set_fingerprint == &canonical_pin_fingerprint
                && advisory_lock_state_fingerprint == &expected_lock_fingerprint
                && content_reference_outcome_fingerprint == &expected_outcome_fingerprint
                && *durable_through_sequence > 0
            {
                return Ok(());
            }
            return Err(DfsPosixError::Dfs(DfsError::Distributed {
                message: format!(
                    "destination returned a mismatched object-family adoption receipt for {}",
                    object.object_id
                ),
            }));
        }
        if pin_transfer_id.as_deref().is_none_or(str::is_empty) {
            return Err(DfsPosixError::Dfs(DfsError::Distributed {
                message: format!(
                    "pin-aware cross-shard adoption of {} omitted its stable transfer identity",
                    object.object_id
                ),
            }));
        }
        return Err(DfsPosixError::Dfs(DfsError::Distributed {
            message: format!(
                "destination did not return an exact current object-family adoption receipt for {}",
                object.object_id
            ),
        }));
    }
    let DfsNamespaceOperation::AdoptObjectAtPath {
        object,
        advisory_lock_state: Some(source_state),
        ..
    } = operation
    else {
        return Ok(());
    };
    let (_, expected_fingerprint) =
        crate::advisory_lock::prepare_advisory_lock_state_for_migration(source_state).map_err(
            |source| {
                DfsPosixError::Dfs(DfsError::Serialization {
                    message: format!(
                        "encode advisory-lock migration receipt for {}: {source}",
                        object.object_id
                    ),
                })
            },
        )?;
    if matches!(
        result,
        Some(DfsPosixCoordinationResult::AdvisoryLockMigration {
            object_id,
            state_fingerprint,
            durable_through_sequence,
        }) if object_id == &object.object_id
            && state_fingerprint == &expected_fingerprint
            && *durable_through_sequence > 0
    ) {
        return Ok(());
    }
    Err(DfsPosixError::Dfs(DfsError::Distributed {
        message: format!(
            "destination did not return an exact quorum-durable advisory-lock migration receipt for {}; retry after every involved metadata authority supports lock-state adoption",
            object.object_id
        ),
    }))
}

fn validate_cross_shard_adoption_source_pin_set(
    operation: &DfsNamespaceOperation,
    metadata_backend: Option<&dyn crate::DfsMetadataBackend>,
) -> Result<()> {
    let DfsNamespaceOperation::AdoptObjectAtPath {
        object,
        version_pin_set_fingerprint: Some(_),
        ..
    } = operation
    else {
        return Ok(());
    };
    let current_pins = metadata_backend
        .map(|backend| backend.version_pins_for_object(&object.object_id))
        .transpose()?
        .unwrap_or_default();
    validate_cross_shard_adoption_source_pin_records(operation, &current_pins)
}

fn validate_cross_shard_adoption_source_pin_records(
    operation: &DfsNamespaceOperation,
    current_pins: &[crate::DfsMetadataVersionPinRecord],
) -> Result<()> {
    let DfsNamespaceOperation::AdoptObjectAtPath {
        object,
        version_pins,
        version_pin_set_fingerprint: Some(expected_fingerprint),
        ..
    } = operation
    else {
        return Ok(());
    };
    let captured_fingerprint =
        crate::protocol::cross_shard_version_pin_set_fingerprint(object, version_pins)
            .map_err(DfsPosixError::from)?;
    if &captured_fingerprint != expected_fingerprint {
        return Err(DfsPosixError::Dfs(DfsError::Distributed {
            message: format!(
                "source cross-shard adoption payload for {} has a non-canonical durable version-pin fingerprint",
                object.object_id
            ),
        }));
    }
    let current_fingerprint =
        crate::protocol::cross_shard_version_pin_set_fingerprint(object, current_pins)
            .map_err(DfsPosixError::from)?;
    if &current_fingerprint == expected_fingerprint {
        return Ok(());
    }
    Err(DfsPosixError::Dfs(DfsError::Distributed {
        message: format!(
            "source durable version-pin set changed while adopting {}; retry the object-family copy before source eviction",
            object.object_id
        ),
    }))
}

impl<T> NetworkedDfsService<T>
where
    T: crate::AsyncDfsMessageTransport + crate::DfsTransportIdentity + DfsMessageTransport,
{
    pub(crate) async fn route_placement_namespace_operation_with_request_id_and_result_async(
        &mut self,
        operation_id: String,
        primary_node_id: NodeId,
        operation: DfsNamespaceOperation,
    ) -> Result<Vec<DfsObjectMetadata>> {
        let DfsNamespaceOperation::ReconcilePlacement {
            path, object_id, ..
        } = &operation
        else {
            return Err(DfsPosixError::Dfs(DfsError::Metadata {
                message: "async placement routing requires ReconcilePlacement".into(),
            }));
        };
        let file_system_id = sifs_file_system_id();
        let mut primary = primary_node_id;
        loop {
            if primary == self.node_id && !self.transport.delegates_local_namespace_authority() {
                self.execute_posix_coordination_operation_local(&operation)?;
                return self
                    .current_read_object_metadata(object_id)
                    .map(|object| vec![object])
                    .map_err(DfsPosixError::Dfs)
                    .map_err(super::metadata::committed_write_observation_error);
            }
            // Placement consumes the owner's committed object result. It does
            // not serve a requester read and has no journal-replay obligation.
            let mut routed = match self
                .route_placement_namespace_operation_to_metadata_primary_with_request_id_and_options(
                    operation_id.clone(), file_system_id.clone(), primary.clone(), operation.clone(),
                    DFS_NO_CALLER_BUDGET, false, false,
                ).await {
                Ok(result) => result,
                Err(error @ DfsError::Network { .. }) => {
                    // Placement runs under its coordinator's own retries: it
                    // goes on only when the record already moved.
                    match self.primary_after_record_change(&file_system_id, &operation, &primary, true) {
                        Some(next) => {
                            primary = next;
                            continue;
                        }
                        None => return Err(DfsPosixError::Dfs(error)),
                    }
                }
                Err(error) => return Err(DfsPosixError::Dfs(error)),
            };
            if routed.result == DfsNamespaceResult::Applied && routed.synced_path_objects.is_empty()
            {
                // Older peers omit placement objects. Confirm their result
                // through the existing authoritative read, without journal
                // replay or installation into the coordinator's replica.
                let request_id = self.next_request_id();
                routed = self.route_placement_namespace_operation_to_metadata_primary_with_request_id_and_options(
                    request_id, file_system_id.clone(), primary.clone(),
                    DfsNamespaceOperation::LookupPaths { paths: vec![path.clone()] },
                    DFS_NO_CALLER_BUDGET, false, false,
                ).await.map_err(DfsPosixError::Dfs)
                    .map_err(super::metadata::committed_write_observation_error)?;
            }
            match routed.result {
                DfsNamespaceResult::Applied => {
                    if routed
                        .synced_path_objects
                        .iter()
                        .any(|object| object.file_system_id != file_system_id)
                        || (!routed.synced_path_objects.is_empty()
                            && !routed
                                .synced_path_objects
                                .iter()
                                .any(|object| &object.path == path))
                    {
                        return Err(DfsPosixError::Dfs(DfsError::Metadata {
                            message:
                                "placement response does not describe the requested filesystem/path"
                                    .into(),
                        }));
                    }
                    return Ok(routed.synced_path_objects);
                }
                DfsNamespaceResult::Rejected {
                    reason,
                    posix_error,
                    current_primary_node_id,
                } => match current_primary_node_id {
                    // A redirect is followed only to the primary a strictly
                    // newer record of this node's own projection names.
                    Some(current) if current != primary => {
                        match self.primary_after_record_change(
                            &file_system_id,
                            &operation,
                            &primary,
                            false,
                        ) {
                            Some(next) => primary = next,
                            None => {
                                return Err(posix_error_for_namespace_rejection(
                                    reason,
                                    posix_error,
                                ));
                            }
                        }
                    }
                    _ => return Err(posix_error_for_namespace_rejection(reason, posix_error)),
                },
            }
        }
    }
}

/// The paths a namespace mutation's requester answers at, and whether that
/// answer follows a final symlink.
pub(crate) fn namespace_operation_answer_paths(
    operation: &DfsNamespaceOperation,
) -> Vec<(&str, bool)> {
    match operation {
        DfsNamespaceOperation::Mkdir { path }
        | DfsNamespaceOperation::MkdirWithAttrs { path, .. }
        | DfsNamespaceOperation::MkdirAtNoLinks { path, .. }
        | DfsNamespaceOperation::MkdirAtNoLinksWithAttrs(crate::DfsMkdirAtNoLinksWithAttrs {
            path,
            ..
        })
        | DfsNamespaceOperation::MkdirAll { path }
        | DfsNamespaceOperation::Rmdir { path }
        | DfsNamespaceOperation::ConditionalRmdir { path, .. }
        | DfsNamespaceOperation::Unlink { path }
        | DfsNamespaceOperation::ConditionalUnlink { path, .. }
        | DfsNamespaceOperation::SetSymlinkOwner { path, .. } => vec![(path, false)],
        DfsNamespaceOperation::SetMode { path, .. }
        | DfsNamespaceOperation::SetOwner { path, .. } => {
            vec![(path, true)]
        }
        DfsNamespaceOperation::SetTimes {
            path,
            follow_symlink,
            ..
        } => vec![(path, *follow_symlink)],
        DfsNamespaceOperation::Hardlink { link_path, .. } => vec![(link_path, false)],
        DfsNamespaceOperation::Rename { from, to }
        | DfsNamespaceOperation::ConditionalRename { from, to, .. }
        | DfsNamespaceOperation::RenameSingleNamespaceAtomic { from, to, .. }
        | DfsNamespaceOperation::RenameDirectoryBounded { from, to, .. } => {
            vec![(to, true), (from, false)]
        }
        _ => Vec::new(),
    }
}

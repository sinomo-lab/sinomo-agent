//! Write ownership and timeout service operations.
//!
//! This module owns user-facing control operations that adjust write
//! lifecycle state outside the normal stage/commit data path: confirmed
//! write timeout handling, aborts, and object metadata selection for writes.

use crate::*;

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    pub fn handle_confirmed_write_timeout(
        &mut self,
        intent_id: &str,
        action: DfsConfirmedTimeoutAction,
    ) -> Result<DfsConfirmedTimeoutOutcome, DfsError> {
        match action {
            DfsConfirmedTimeoutAction::KeepPending => match self.write_outcome(intent_id)? {
                NetworkedDfsWriteOutcome::Pending {
                    intent_id,
                    durable_receipts,
                    required_receipts,
                } => Ok(DfsConfirmedTimeoutOutcome::StillPending {
                    intent_id,
                    durable_receipts,
                    required_receipts,
                }),
                outcome @ NetworkedDfsWriteOutcome::Committed { .. } => {
                    Ok(DfsConfirmedTimeoutOutcome::Committed(outcome))
                }
            },
            DfsConfirmedTimeoutAction::Abort => {
                let content_hash = self
                    .retained_routed_write(intent_id)
                    .and_then(|pending| pending.command)
                    .map(|command| crate::intent::routed_write_command_content_hash(&command));
                let terminal = self.abort_pending_write(intent_id)?;
                if terminal.state == DfsWriteIntentState::Committed {
                    // The write committed before its abort reached it.
                    return Ok(DfsConfirmedTimeoutOutcome::Committed(
                        NetworkedDfsWriteOutcome::Committed {
                            intent_id: terminal.intent_id,
                            version: terminal.target_version,
                            content_hash: content_hash.unwrap_or_default(),
                            repair_jobs: Vec::new(),
                        },
                    ));
                }
                Ok(DfsConfirmedTimeoutOutcome::Aborted {
                    intent_id: intent_id.to_string(),
                })
            }
            DfsConfirmedTimeoutAction::DowngradeToEventual {
                min_commit_replicas,
            } => {
                let intent = self.coordinator.intent(intent_id).cloned().ok_or_else(|| {
                    DfsError::Distributed {
                        message: format!("unknown intent: {intent_id}"),
                    }
                })?;
                let policy = intent
                    .policy
                    .with_counts(min_commit_replicas, intent.policy.desired_replicas)?;
                let updated_intent = self
                    .coordinator
                    .downgrade_intent_policy(intent_id, policy)?;
                let content_hash = self
                    .writes
                    .pending_writes
                    .get(intent_id)
                    .map(|pending| pending.content_hash.clone());
                self.put_metadata_intent(&updated_intent, content_hash.as_deref())?;
                self.try_apply_committed_intent_if_ready(intent_id)?;
                Ok(DfsConfirmedTimeoutOutcome::Downgraded(
                    self.write_outcome(intent_id)?,
                ))
            }
        }
    }

    pub(crate) fn current_object_for_write(
        &mut self,
        object_id: &DfsObjectId,
    ) -> Result<DfsObjectMetadata, DfsError> {
        let memory_object = self.metadata.object(object_id).cloned();
        if let Some(memory_object) = memory_object.as_ref() {
            // Writes must not race an in-flight cross-shard move of the
            // object's path; the move would fork the object between the
            // source and destination shards.
            self.ensure_object_not_in_cross_shard_flight(memory_object)?;
        }
        if let Some(backend) = self.metadata_backend.as_ref()
            && let Some(backend_object) = backend.get_object(object_id)?
        {
            self.ensure_object_not_in_cross_shard_flight(&backend_object)?;
            if let Some(memory_object) = memory_object.as_ref()
                && self.local_write_view_overrides_backend(
                    object_id,
                    memory_object,
                    Some(&backend_object),
                )
            {
                self.coordinator.set_committed_version(
                    memory_object.file_system_id.clone(),
                    memory_object.object_id.clone(),
                    memory_object.version.clone(),
                );
                return Ok(memory_object.clone());
            }
            self.coordinator.set_committed_version(
                backend_object.file_system_id.clone(),
                backend_object.object_id.clone(),
                backend_object.version.clone(),
            );
            self.metadata.add_object(backend_object.clone())?;
            return Ok(backend_object);
        }
        if let Some(memory_object) = memory_object {
            return Ok(memory_object);
        }
        // An unfinished create has no namespace head. Its current native owner
        // may still fetch/stage the original write from its durable descriptor.
        // Do not add that descriptor to the namespace or committed-version view.
        if self.control_plane.is_some()
            && let Some(intent) = self
                .coordinator
                .pending_current_create_for_object(object_id)
                .cloned()
            && let Some(record) = self
                .metadata_backend
                .as_ref()
                .map(|backend| backend.get_intent(object_id, &intent.intent_id))
                .transpose()?
                .flatten()
        {
            if !distributed_intent_matches_record(&intent, &record) {
                return Err(DfsError::Metadata {
                    message: "pending create differs from its original durable intent".into(),
                });
            }
            if self.local_pending_write_authority_shard(&record)?.is_some()
                && let Some(object) = record.object_metadata
            {
                self.ensure_object_not_in_cross_shard_flight(&object)?;
                return Ok(object);
            }
        }
        self.metadata
            .object(object_id)
            .cloned()
            .ok_or_else(|| DfsError::UnknownObject {
                object_id: object_id.clone(),
            })
    }

    /// Abort this requester's pending write `intent_id`. Returns the write's
    /// terminal intent: aborted, or committed when the write committed
    /// before its abort reached it.
    pub fn abort_pending_write(
        &mut self,
        intent_id: &str,
    ) -> Result<DistributedWriteIntent, DfsError> {
        if self.transport.delegates_local_namespace_authority()
            || self.writes.pending_routed_writes.contains_key(intent_id)
        {
            return self.route_pending_write_abort(intent_id);
        }
        self.abort_pending_write_locally(intent_id)
    }

    pub(crate) fn abort_pending_write_locally(
        &mut self,
        intent_id: &str,
    ) -> Result<DistributedWriteIntent, DfsError> {
        let original =
            self.coordinator
                .intent(intent_id)
                .cloned()
                .ok_or_else(|| DfsError::Distributed {
                    message: format!("unknown pending write intent: {intent_id}"),
                })?;
        if original.state != DfsWriteIntentState::AwaitingReceipts {
            return Err(DfsError::Distributed {
                message: "closed write intent cannot be aborted".into(),
            });
        }
        if let Some(committed) =
            self.resolve_prepared_write_before_abort(&original.object_id, intent_id)?
        {
            return Ok(committed);
        }
        let content_hash = self
            .writes
            .pending_writes
            .get(intent_id)
            .map(|pending| pending.content_hash.clone());
        let mut candidate = original.clone();
        candidate.state = DfsWriteIntentState::Aborted;
        // This is desired DATA only. The coordinator remains pending until the
        // existing kernel durably publishes the same terminal intent/resolution.
        self.put_metadata_intent(&candidate, content_hash.as_deref())?;
        let record = self
            .metadata_backend
            .as_ref()
            .ok_or_else(|| DfsError::Metadata {
                message: "write abort requires an actual durable backend".into(),
            })?
            .get_intent(&original.object_id, intent_id)?
            .ok_or_else(|| DfsError::Metadata {
                message: "write abort lost its actual durable terminal intent".into(),
            })?;
        let terminal = crate::intent::distributed_intent_from_record(&record);
        if terminal != candidate || record.status != DfsWriteIntentStatus::Aborted {
            return Err(DfsError::Metadata {
                message: "write abort did not retain its exact terminal body".into(),
            });
        }
        self.retire_aborted_write_execution(&terminal)?;
        Ok(terminal)
    }

    /// A write is aborted locally only while it has no durable prepared
    /// change. Once it has one, a member may hold the change and finish it,
    /// so the abort resolves it by committing instead: the write's committed
    /// intent is the answer, and a change that still cannot commit keeps its
    /// unknown outcome. `None` when the write has no prepared change.
    fn resolve_prepared_write_before_abort(
        &mut self,
        object_id: &DfsObjectId,
        intent_id: &str,
    ) -> Result<Option<DistributedWriteIntent>, DfsError> {
        let Some(record) = self
            .metadata_backend
            .as_ref()
            .map(|backend| backend.prepared_operation_record(&format!("write:{intent_id}")))
            .transpose()?
            .flatten()
            .filter(|record| record.status == DfsPreparedOperationStatus::Prepared)
        else {
            return Ok(None);
        };
        let digest = record.digest.clone();
        let recovered = self.recover_one_prepared_operation(record)?;
        let committed = self
            .metadata_backend
            .as_ref()
            .expect("prepared record came from this backend")
            .get_intent(object_id, intent_id)?
            .filter(|row| row.status == DfsWriteIntentStatus::Committed)
            .map(|row| crate::intent::distributed_intent_from_record(&row));
        match committed {
            Some(committed) => Ok(Some(committed)),
            None => Err(DfsError::MetadataCommitOutcomeUnknown {
                file_system_id: digest.file_system_id.clone(),
                shard_id: digest.shard_id.0.clone(),
                epoch: digest.owner_epoch,
                operation_id: digest.operation_id.clone(),
                cause: crate::DfsCommitOutcomeUnknownCause::Interrupted {
                    detail: format!(
                        "a durable prepared write can no longer be aborted (recovered: {recovered})"
                    ),
                },
                current_primary_node_id: None,
            }),
        }
    }

    fn retire_aborted_write_execution(
        &mut self,
        terminal: &DistributedWriteIntent,
    ) -> Result<(), DfsError> {
        if let Some(current) = self.coordinator.intent(&terminal.intent_id).cloned() {
            let mut expected = current.clone();
            expected.state = DfsWriteIntentState::Aborted;
            if &expected != terminal {
                return Err(DfsError::Metadata {
                    message: "aborted terminal body differs from live execution".into(),
                });
            }
            if current.state == DfsWriteIntentState::AwaitingReceipts {
                self.coordinator.abort_intent(&terminal.intent_id)?;
            } else if current.state != DfsWriteIntentState::Aborted {
                return Err(DfsError::Metadata {
                    message: "closed live execution differs from durable abort".into(),
                });
            }
        }
        self.remove_pending_write_state(&terminal.intent_id);
        Ok(())
    }

    /// The original request this requester retains for its write `intent_id`.
    fn retained_routed_write(&self, intent_id: &str) -> Option<crate::PendingRoutedWrite> {
        self.writes
            .pending_routed_writes
            .get(intent_id)
            .and_then(|tracked| {
                // A real remote intent is an alias whose body intentionally
                // lives only on the original canonical request.
                self.writes
                    .pending_routed_writes
                    .get(&tracked.canonical_request_id)
            })
            .cloned()
            .or_else(|| {
                self.writes
                    .pending_routed_writes
                    .values()
                    .find(|pending| {
                        pending.command.as_ref().is_some_and(|command| {
                            crate::intent::stable_write_intent_id(
                                &command.request.requesting_node_id,
                                &command.request.object_id,
                                &command.request_id,
                            ) == intent_id
                        })
                    })
                    .cloned()
            })
    }

    fn route_pending_write_abort(
        &mut self,
        intent_id: &str,
    ) -> Result<DistributedWriteIntent, DfsError> {
        // Only the original retained request supplies this locator. An absent or
        // expired request is uncertainty, never permission to guess a write owner.
        let pending =
            self.retained_routed_write(intent_id)
                .ok_or_else(|| DfsError::Distributed {
                    message: format!("pending write {intent_id} has no retained original request"),
                })?;
        let command = pending
            .command
            .as_ref()
            .ok_or_else(|| DfsError::Distributed {
                message: "completed or expired routed writes cannot authorize an abort".into(),
            })?;
        if command.request.requesting_node_id != self.node_id {
            return Err(DfsError::Distributed {
                message: "write abort requires its original authenticated requester".into(),
            });
        }
        let object = match self.current_read_object_metadata(&command.request.object_id) {
            Ok(object) => object,
            Err(DfsError::UnknownObject { .. }) => {
                command
                    .object_metadata
                    .clone()
                    .ok_or_else(|| DfsError::Distributed {
                        message: "pending create abort has no original object locator".into(),
                    })?
            }
            Err(error) => return Err(error),
        };
        let shard = self
            .select_metadata_shard_for_object(&object)?
            .ok_or_else(|| crate::service_replica::missing_metadata_shard_assignment(&object))?;
        let actual_intent_id = crate::intent::stable_write_intent_id(
            &command.request.requesting_node_id,
            &command.request.object_id,
            &command.request_id,
        );
        if pending
            .remote_intent_id
            .as_ref()
            .is_some_and(|actual| actual != &actual_intent_id)
        {
            return Err(DfsError::Distributed {
                message: "pending write abort changed its original stable intent binding".into(),
            });
        }
        let abort_id = pending_write_abort_request_id(&actual_intent_id);
        let operation = DfsNamespaceOperation::AbortPendingWrite {
            path: object.path,
            object_id: command.request.object_id.clone(),
            target_version: command.request.target_version.clone(),
            intent_id: actual_intent_id.clone(),
            write_operation_id: command.request_id.clone(),
        };
        let followed = self.route_namespace_following_record(
            &abort_id,
            &command.request.file_system_id,
            shard.primary_node_id,
            &operation,
            crate::DFS_NO_CALLER_BUDGET,
            false,
            false,
        )?;
        let intent = match followed {
            crate::service_record_follow::DfsFollowedNamespaceRoute::Settled(response) => {
                match (response.result, response.posix_coordination_result) {
                    (
                        DfsNamespaceResult::Applied,
                        Some(DfsPosixCoordinationResult::AbortedWriteIntent(intent)),
                    ) => *intent,
                    (
                        DfsNamespaceResult::Rejected {
                            reason,
                            posix_error:
                                posix_error @ Some(DfsNamespacePosixError::CommitOutcomeUnknown {
                                    ..
                                }),
                            ..
                        },
                        _,
                    ) => {
                        // Still unknown when the caller's budget ended.
                        return Err(
                            crate::service_routed_namespace::dfs_error_from_posix_namespace_sync(
                                crate::posix_model::posix_error_for_namespace_rejection(
                                    reason,
                                    posix_error,
                                ),
                            ),
                        );
                    }
                    (DfsNamespaceResult::Rejected { reason, .. }, _) => {
                        return Err(DfsError::Distributed { message: reason });
                    }
                    _ => {
                        return Err(DfsError::Distributed {
                            message: "write abort lacks its actual typed durable intent outcome"
                                .into(),
                        });
                    }
                }
            }
            // Authority moved to this node: it closes the intent itself.
            crate::service_record_follow::DfsFollowedNamespaceRoute::LocalAuthority => {
                let requester = self.node_id.clone();
                self.abort_routed_pending_write(
                    &requester,
                    &command.request.file_system_id,
                    &operation,
                )?
            }
        };
        if !matches!(
            intent.state,
            DfsWriteIntentState::Aborted | DfsWriteIntentState::Committed
        ) || intent.intent_id != actual_intent_id
            || intent.file_system_id != command.request.file_system_id
            || intent.object_id != command.request.object_id
            || intent.target_version != command.request.target_version
            || intent.requesting_node_id != self.node_id
            || intent.operation_id.as_deref() != Some(command.request_id.as_str())
        {
            return Err(DfsError::Distributed {
                message: "write abort response changed its exact original intent binding".into(),
            });
        }
        self.abandon_pending_routed_write(&pending.canonical_request_id);
        Ok(intent)
    }

    /// The answer to an abort of a write whose row is already closed: an
    /// aborted row answers the abort that closed it, and a committed one
    /// answers with the commit, which the abort leaves in place. An open row
    /// has no such answer.
    fn closed_write_abort_answer(
        record: &DfsWriteIntentRecord,
    ) -> Result<Option<DistributedWriteIntent>, DfsError> {
        match &record.status {
            DfsWriteIntentStatus::Aborted | DfsWriteIntentStatus::Committed => {
                Ok(Some(crate::intent::distributed_intent_from_record(record)))
            }
            status if crate::intent::write_intent_status_is_active(status) => Ok(None),
            _ => Err(DfsError::Distributed {
                message: "closed write intent cannot be aborted".into(),
            }),
        }
    }

    pub(crate) fn abort_routed_pending_write(
        &mut self,
        requester: &sinomo_core::node::NodeId,
        file_system_id: &DfsFileSystemId,
        operation: &DfsNamespaceOperation,
    ) -> Result<DistributedWriteIntent, DfsError> {
        let DfsNamespaceOperation::AbortPendingWrite {
            path,
            object_id,
            target_version,
            intent_id,
            write_operation_id,
        } = operation
        else {
            return Err(DfsError::Distributed {
                message: "invalid write abort operation".into(),
            });
        };
        crate::service_routed_write::validate_write_operation_id(write_operation_id)?;
        let record = self
            .metadata_backend
            .as_ref()
            .ok_or_else(|| DfsError::Metadata {
                message: "write abort requires actual durable metadata".into(),
            })?
            .get_intent(object_id, intent_id)?
            .ok_or_else(|| DfsError::Distributed {
                message: "write abort has no exact durable intent".into(),
            })?;
        if record.file_system_id != *file_system_id
            || record.object_id != *object_id
            || record.target_version != *target_version
            || record.intent_id != *intent_id
            || record.coordinator_node_id != *requester
            || record.operation_id.as_deref() != Some(write_operation_id.as_str())
            || crate::intent::stable_write_intent_id(requester, object_id, write_operation_id)
                != *intent_id
        {
            return Err(DfsError::Distributed {
                message: "write abort changed its original durable actor or intent binding".into(),
            });
        }
        record
            .publication
            .validate()
            .map_err(|message| DfsError::Metadata { message })?;
        record.policy.validate()?;
        let actual = match self.current_read_object_metadata(object_id) {
            Ok(object) => object,
            Err(DfsError::UnknownObject { .. }) => {
                record
                    .object_metadata
                    .clone()
                    .ok_or_else(|| DfsError::Distributed {
                        message: "pending create abort has no durable object locator".into(),
                    })?
            }
            Err(error) => return Err(error),
        };
        if actual.object_id != *object_id
            || actual.file_system_id != *file_system_id
            || actual.path != *path
        {
            return Err(DfsError::Distributed {
                message: "write abort path does not name its actual durable object".into(),
            });
        }
        let shard = self
            .select_metadata_shard_for_object(&actual)?
            .ok_or_else(|| crate::service_replica::missing_metadata_shard_assignment(&actual))?;
        if shard.primary_node_id != self.node_id {
            return Err(DfsError::StaleOwnerEpoch {
                file_system_id: shard.file_system_id,
                local_node_id: self.node_id.clone(),
                primary_node_id: shard.primary_node_id,
                epoch: shard.epoch,
            });
        }
        self.ensure_object_not_in_cross_shard_flight(&actual)?;
        if let Some(answer) = Self::closed_write_abort_answer(&record)? {
            if answer.state == DfsWriteIntentState::Aborted {
                // Replay the same actual durable outcome; never author another body.
                self.retire_aborted_write_execution(&answer)?;
            }
            return Ok(answer);
        }
        if record.publication.is_current()
            && record
                .base_version
                .as_ref()
                .is_some_and(|base| base != &actual.version)
        {
            return Err(DfsError::Distributed {
                message: "write abort observed a changed current head".into(),
            });
        }
        // Reuse normal per-intent hydration on the actual admitted owner.
        // It restores only real durable bodies, receipts and content sources,
        // and adopts the write at this node's epoch.
        self.restore_pending_write_for_intent_if_missing(intent_id, object_id)?;
        // The write's final prepare decides before its row does. Adoption
        // recovers it only when it raises the write to this node's epoch; a
        // write this node already holds at its epoch can have a final prepare
        // that this node made from a live copy and has not committed. The
        // abort commits it, and that commit answers the abort.
        if let Some(committed) = self.resolve_prepared_write_before_abort(object_id, intent_id)? {
            return Ok(committed);
        }
        // The row as it now stands decides the abort.
        let record = self
            .metadata_backend
            .as_ref()
            .expect("checked actual backend")
            .get_intent(object_id, intent_id)?
            .ok_or_else(|| DfsError::Metadata {
                message: "write abort lost its exact durable intent".into(),
            })?;
        if let Some(answer) = Self::closed_write_abort_answer(&record)? {
            return Ok(answer);
        }
        let intent = crate::intent::distributed_intent_from_record(&record);
        if self.coordinator.intent(intent_id) != Some(&intent) {
            return Err(DfsError::Distributed {
                message: "live write intent differs from its actual durable body".into(),
            });
        }
        // This call can finish a prepared write. The row must certify
        // the same result the resolver returned, with the original body.
        let answer = self.abort_pending_write_locally(intent_id)?;
        let resolved = self
            .metadata_backend
            .as_ref()
            .expect("checked actual backend")
            .get_intent(object_id, intent_id)?
            .ok_or_else(|| DfsError::Metadata {
                message: "write abort lost its actual durable terminal intent".into(),
            })?;
        let mut expected = intent;
        expected.state = answer.state.clone();
        if answer != expected
            || Self::closed_write_abort_answer(&resolved)?.as_ref() != Some(&answer)
        {
            return Err(DfsError::Metadata {
                message: "write abort changed its exact durable intent body".into(),
            });
        }
        Ok(answer)
    }
}

/// The request id of every abort of the write `intent_id`: it derives from
/// the intent the abort closes, so every attempt of every call is the same
/// request, and the primary answers a repeat from the intent's row.
pub(crate) fn pending_write_abort_request_id(intent_id: &str) -> String {
    format!("abort:{}", blake3::hash(intent_id.as_bytes()).to_hex())
}

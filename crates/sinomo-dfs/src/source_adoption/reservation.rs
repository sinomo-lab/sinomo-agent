//! Source family reservations over the source adoption route: a
//! destination's claim of a reservation at the source shard's primary, a
//! coordinator's inspection of an adoption at the target shard's primary,
//! and the witness a destination prepares a claimed adoption under.
//!
//! Every request here is sent with the sending work's lanes and admission
//! released (see [`SourceAdoptionCallPhase`]), and every answering node
//! takes its own shard's exact mutation admission, so no node waits on a
//! lane while it holds one.
use super::*;

/// One source adoption request a work hands to its host: the host sends it
/// once the work's lanes and admission have ended and runs the work again
/// with its answer.
#[derive(Debug)]
pub(crate) struct SourceAdoptionCallPhase {
    pub(crate) actor: Arc<DfsSourceAdoptionActor>,
    pub(crate) node: NodeId,
    /// The call's identity within its work, the same on the re-run.
    pub(crate) key: String,
    pub(crate) request: DfsSourceAdoptionRequest,
    /// The requester's budget, if the work it runs for set one.
    pub(crate) deadline: Option<std::time::Instant>,
    /// The step claim of the job whose step handed this call off.
    pub(crate) job_claim: Option<crate::maintenance::job_claims::DfsJobStepClaim>,
}

impl SourceAdoptionCallPhase {
    /// Send the call. A call that fails says nothing of its outcome: its
    /// work's host paces it as an undecided phase (a job step runs again on
    /// its re-send timer or an event that can end the uncertainty).
    pub(super) fn dispatch(
        mut self,
    ) -> std::result::Result<CompletedRemoteNamespacePhase, crate::DfsError> {
        let job_claim = self.job_claim.take();
        let answer = if self.node == self.actor.node {
            self.actor.handle_rpc(&self.actor.node, self.request)
        } else {
            self.actor
                .call_rpc_before(&self.node, &self.request, self.deadline)
        };
        match answer {
            Ok(answer) => Ok(CompletedRemoteNamespacePhase::SourceAdoptionAnswered {
                key: self.key,
                answer: Ok(answer),
                job_claim,
            }),
            Err(cause) => {
                if let Some(mut claim) = job_claim {
                    claim.leave_phase();
                }
                Err(crate::DfsError::NetworkDelivery {
                    delivery_state: sinomo_core::network::NetworkDeliveryState::PossiblyApplied,
                    message: format!(
                        "source adoption call to {} decided nothing: {cause}",
                        self.node
                    ),
                })
            }
        }
    }
}

impl DfsSourceAdoptionActor {
    /// `shard_id`'s record in this node's projection.
    fn current_shard_record(
        &self,
        file_system_id: &crate::DfsFileSystemId,
        shard_id: &crate::DfsMetadataShardId,
    ) -> Result<DfsMetadataShardConfig> {
        if *self.shutdown.borrow() || self.shutdown.has_changed().is_err() {
            return Err(error("native component closed"));
        }
        self.authority
            .configuration_snapshot()
            .metadata_shards(file_system_id)
            .map_err(error)?
            .ok_or_else(|| error("shard configuration projection unavailable"))?
            .into_iter()
            .find(|shard| shard.shard_id == shard_id.0)
            .ok_or_else(|| error("shard is not configured"))
    }

    /// Claim `phase_id`'s reservation, at this node as the source shard's
    /// current primary, for the adoption the target shard's current primary
    /// `caller` prepares in `target_scope`.
    pub(super) fn claim_reservation(
        &self,
        caller: &NodeId,
        phase_id: &str,
        source_shard_id: &crate::DfsMetadataShardId,
        target_scope: &DfsPreparedOperationScope,
    ) -> Result<(crate::DfsSourceFamilyReservation, DfsCrossShardSourceFamily)> {
        let source = self.current_shard_record(&target_scope.file_system_id, source_shard_id)?;
        if source.primary_node_id != self.node {
            return Err(error(
                "reservation claim is not at the source shard's primary",
            ));
        }
        let target =
            self.current_shard_record(&target_scope.file_system_id, &target_scope.shard_id)?;
        if &target.primary_node_id != caller || target.epoch != target_scope.owner_epoch {
            return Err(error(
                "reservation claim is not from the target shard's primary at its epoch",
            ));
        }
        let data_dir = sinomo_core::local::SinomoDataDir::new(&self.data_root);
        crate::runtime_host::with_daemon_dfs_exact_shard_service(
            &data_dir,
            &self.runtime,
            &source,
            "source-family-claim",
            |service| service.claim_source_family_reservation(&source, phase_id, target_scope),
        )
        .map_err(error)?
        .map_err(error)
    }

    /// The claim of `phase_id`'s reservation for `target_scope` and the
    /// family it reserves, at this node as the source shard's current
    /// primary, for the target shard's current primary `caller`, which holds
    /// a prepare of that claimed adoption from an earlier epoch.
    pub(super) fn witness_reservation(
        &self,
        caller: &NodeId,
        phase_id: &str,
        source_shard_id: &crate::DfsMetadataShardId,
        target_scope: &DfsPreparedOperationScope,
    ) -> Result<(crate::DfsSourceFamilyReservation, DfsCrossShardSourceFamily)> {
        let source = self.current_shard_record(&target_scope.file_system_id, source_shard_id)?;
        if source.primary_node_id != self.node {
            return Err(error(
                "reservation witness is not at the source shard's primary",
            ));
        }
        let target =
            self.current_shard_record(&target_scope.file_system_id, &target_scope.shard_id)?;
        if &target.primary_node_id != caller || target.epoch < target_scope.owner_epoch {
            return Err(error(
                "reservation witness is not for the target shard's current primary",
            ));
        }
        let data_dir = sinomo_core::local::SinomoDataDir::new(&self.data_root);
        crate::runtime_host::with_daemon_dfs_exact_shard_service(
            &data_dir,
            &self.runtime,
            &source,
            "source-family-witness",
            |service| service.witness_source_family_reservation(phase_id, target_scope),
        )
        .map_err(error)?
        .map_err(error)
    }

    /// The outcome of the adoption chain `scope` names, at this node as the
    /// target shard's current primary, from the shard's rows under its exact
    /// mutation admission.
    pub(super) fn inspect_adoption(
        &self,
        scope: &DfsPreparedOperationScope,
    ) -> Result<DfsSourceAdoptionOutcome> {
        let target = self.current_shard_record(&scope.file_system_id, &scope.shard_id)?;
        if target.primary_node_id != self.node || target.epoch < scope.owner_epoch {
            return Err(error(
                "adoption inspection is not at the target shard's primary",
            ));
        }
        let data_dir = sinomo_core::local::SinomoDataDir::new(&self.data_root);
        crate::runtime_host::with_daemon_dfs_exact_shard_service(
            &data_dir,
            &self.runtime,
            &target,
            "adoption-outcome",
            |service| {
                service
                    .metadata_backend
                    .as_ref()
                    .ok_or_else(|| error("adoption inspection has no metadata backend"))?
                    .adoption_outcome_on_shard(scope)
            },
        )
        .map_err(error)?
    }
}

/// A destination's claim of a source family reservation, which authorizes
/// the one adoption the claim names. It holds what the destination checks
/// the adoption against; no call is made while the adoption is prepared or
/// committed.
pub struct DfsReservationWitness {
    pub(crate) reservation: crate::DfsSourceFamilyReservation,
    family: DfsCrossShardSourceFamily,
    binding: crate::DfsSourceAdoptionBinding,
    target_scope: DfsPreparedOperationScope,
    bound_digest: OnceLock<DfsPreparedOperationDigest>,
}

impl std::fmt::Debug for DfsReservationWitness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DfsReservationWitness")
            .field("phase", &self.reservation.phase_id)
            .field("target", &self.target_scope)
            .finish_non_exhaustive()
    }
}

impl DfsReservationWitness {
    /// The witness of `reservation` as claimed for `target_scope`, with the
    /// family the source read under the claim. The family must be the one
    /// the reservation captured, and `binding` the one it bound.
    pub(crate) fn new(
        reservation: crate::DfsSourceFamilyReservation,
        family: DfsCrossShardSourceFamily,
        source: &crate::DfsSourceFamilyRef,
        target_scope: DfsPreparedOperationScope,
    ) -> Result<Self> {
        let claimed = matches!(&reservation.state,
            crate::DfsSourceFamilyReservationState::Claimed { target } if *target == target_scope);
        if !claimed
            || reservation.phase_id != source.phase_id
            || reservation.family_digest != source.family_digest
            || reservation.expected_source != source.expected_source
            || reservation.binding_digest != source.binding.digest()?
            || family.source_object != reservation.expected_source
            || crate::metadata_records::source_family_digest(&family)? != reservation.family_digest
        {
            return Err(error(
                "claimed reservation differs from the adoption it authorizes",
            ));
        }
        Ok(Self {
            reservation,
            family,
            binding: source.binding.clone(),
            target_scope,
            bound_digest: OnceLock::new(),
        })
    }

    pub(super) fn validate_for<'a>(
        &'a self,
        payload: &DfsPreparedOperationPayload,
        digest: &DfsPreparedOperationDigest,
    ) -> Result<Option<&'a DfsCrossShardSourceFamily>> {
        // The claimed prepare, or a `recover:` replacement of it that a
        // later epoch of the shard prepares from the same body.
        if !crate::metadata_records::commits_claimed_adoption(&self.target_scope, digest)
            || DfsPreparedOperationDigest::at_sequence(payload, digest.prepare_sequence)? != *digest
        {
            return Err(error("adoption body differs from its claimed scope"));
        }
        if self.bound_digest.get_or_init(|| digest.clone()) != digest {
            return Err(error("claimed adoption's prepare changed"));
        }
        validate_adoption_namespace_count_for(
            self.binding.promotion_alias.as_ref(),
            None,
            &self.family.source_object,
            &self.reservation.destination,
            payload,
        )?;
        Ok(Some(&self.family))
    }
}

impl<T: crate::DfsMessageTransport> crate::NetworkedDfsService<T> {
    /// Claim `phase_id`'s reservation on this service's primary copy of
    /// `source` for `target_scope`, under the shard's exact mutation
    /// admission the caller holds: the claim reads the row and the family and
    /// writes the claim with no other body landing on the shard in between.
    /// A reservation already claimed for the same scope answers as it is.
    pub(crate) fn claim_source_family_reservation(
        &mut self,
        source: &DfsMetadataShardConfig,
        phase_id: &str,
        target_scope: &DfsPreparedOperationScope,
    ) -> std::result::Result<
        (crate::DfsSourceFamilyReservation, DfsCrossShardSourceFamily),
        crate::DfsError,
    > {
        let job_id = crate::DfsSourceFamilyReservation::job_id_for(phase_id);
        self.publish_from_current_rows(|service| {
            let backend =
                service
                    .metadata_backend
                    .as_mut()
                    .ok_or_else(|| crate::DfsError::Metadata {
                        message: "reservation claim has no metadata backend".into(),
                    })?;
            let job = backend
                .get_namespace_job(&job_id)?
                .filter(|job| job.status == DfsNamespaceJobStatus::Running)
                .ok_or_else(|| crate::DfsError::Metadata {
                    message: format!("no running source family reservation for {phase_id}"),
                })?;
            let reservation = job.source_family_reservation().cloned().ok_or_else(|| {
                crate::DfsError::Metadata {
                    message: "source family reservation row is malformed".into(),
                }
            })?;
            if target_scope.file_system_id != job.file_system_id
                || target_scope.shard_id != reservation.target_shard_id
                || target_scope.operation_id
                    != crate::metadata_records::adoption_operation_id(&reservation.destination)
            {
                return Err(crate::DfsError::Metadata {
                    message: "reservation claim names another adoption".into(),
                });
            }
            use crate::DfsSourceFamilyReservationState as State;
            let next = match &reservation.state {
                State::Bound => Some(State::Claimed {
                    target: target_scope.clone(),
                }),
                State::Claimed { target } if target == target_scope => None,
                State::Claimed { .. } => {
                    return Err(crate::DfsError::Busy {
                        path: reservation.source_path.clone(),
                    });
                }
                State::Released { .. } => {
                    return Err(crate::DfsError::Metadata {
                        message: format!("source family reservation for {phase_id} is released"),
                    });
                }
            };
            let family = backend.capture_cross_shard_source_family(
                &reservation.object_id,
                &reservation.source_path,
            )?;
            if family.source_object != reservation.expected_source
                || crate::metadata_records::source_family_digest(&family)?
                    != reservation.family_digest
            {
                return Err(crate::DfsError::from(
                    MetadataBackendError::SourceFamilyChanged {
                        path: reservation.source_path.clone(),
                    },
                ));
            }
            let Some(state) = next else {
                return Ok((reservation, family));
            };
            let mut claimed = reservation.clone();
            claimed.state = state;
            let mut row = job.clone();
            row.pending_frames = vec![crate::DfsNamespaceJobFrame::SourceFamilyReservation {
                reservation: Box::new(claimed.clone()),
            }];
            row.updated_at = time::OffsetDateTime::now_utc();
            service.publish_metadata_effects_on_shard(
                DfsPreparedOperationScope {
                    file_system_id: job.file_system_id.clone(),
                    shard_id: crate::DfsMetadataShardId::new(source.shard_id.clone()),
                    owner_epoch: source.epoch,
                    operation_id: format!(
                        "source-family-claim:{job_id}:{}",
                        sinomo_core::Id::generate()
                    ),
                },
                Vec::new(),
                Vec::new(),
                vec![crate::DfsPreparedMetadataEffect::PutNamespaceJob { job: row }],
            )?;
            Ok((claimed, family))
        })
    }

    /// The claim of `phase_id`'s reservation for `target_scope` on this
    /// service's primary copy of the source shard, and the family it
    /// reserves, read under the shard's exact mutation admission the caller
    /// holds. Nothing is written.
    pub(crate) fn witness_source_family_reservation(
        &mut self,
        phase_id: &str,
        target_scope: &DfsPreparedOperationScope,
    ) -> std::result::Result<
        (crate::DfsSourceFamilyReservation, DfsCrossShardSourceFamily),
        crate::DfsError,
    > {
        let job_id = crate::DfsSourceFamilyReservation::job_id_for(phase_id);
        let backend = self
            .metadata_backend
            .as_mut()
            .ok_or_else(|| crate::DfsError::Metadata {
                message: "reservation witness has no metadata backend".into(),
            })?;
        let reservation = backend
            .get_namespace_job(&job_id)?
            .filter(|job| job.status == DfsNamespaceJobStatus::Running)
            .and_then(|job| job.source_family_reservation().cloned())
            .ok_or_else(|| crate::DfsError::Metadata {
                message: format!("no running source family reservation for {phase_id}"),
            })?;
        if !matches!(&reservation.state,
            crate::DfsSourceFamilyReservationState::Claimed { target } if target == target_scope)
        {
            return Err(crate::DfsError::Metadata {
                message: "the reservation is not claimed for the prepared adoption".into(),
            });
        }
        let family = backend
            .capture_cross_shard_source_family(&reservation.object_id, &reservation.source_path)?;
        if family.source_object != reservation.expected_source
            || crate::metadata_records::source_family_digest(&family)? != reservation.family_digest
        {
            return Err(crate::DfsError::from(
                MetadataBackendError::SourceFamilyChanged {
                    path: reservation.source_path.clone(),
                },
            ));
        }
        Ok((reservation, family))
    }

    /// The key of the source adoption call `purpose` of the work this
    /// service runs: the work's own request or job, as a routed read's.
    pub(crate) fn source_adoption_call_key(&self, purpose: &str) -> String {
        let owner = match (
            self.read_handoff.job.as_deref(),
            self.namespace_execution.request(),
        ) {
            (Some(job), _) => crate::read_handoff::DfsReadOwner::Job(job.to_owned()).key_owner(),
            (None, Some(request)) => {
                format!("{}/{}", request.requester_node_id, request.request_id)
            }
            (None, None) => String::new(),
        };
        format!("{owner}|source-adoption|{purpose}")
    }

    /// The answer the host brought back for the call `key`, taken once.
    pub(crate) fn take_source_adoption_answer(
        &mut self,
        key: &str,
    ) -> Option<std::result::Result<DfsSourceAdoptionRpcResponse, crate::DfsError>> {
        self.answered_source_adoption_calls.remove(key)
    }

    /// Hand `request` to `node`'s actor to the host, to be sent once this
    /// work's lanes and admission have ended. The returned error ends this
    /// run; the host runs the work again with the answer under `key`.
    pub(crate) fn yield_source_adoption_call(
        &mut self,
        key: String,
        node: NodeId,
        request: DfsSourceAdoptionRequest,
    ) -> crate::DfsError {
        let waits = || crate::DfsError::Network {
            message: "source adoption call waits with the work's lanes released".into(),
        };
        if self.remote_namespace_phase.is_some() {
            return waits();
        }
        let Some(owners) = self.publication_execution.current() else {
            return crate::DfsError::Metadata {
                message: "source adoption call has no runtime custody to yield to".into(),
            };
        };
        let actor = match actor_for_root(owners.data_root()) {
            Ok(actor) => actor,
            Err(error) => return crate::DfsError::from(error),
        };
        self.remote_namespace_phase = Some(Box::new(RemoteNamespacePhase::SourceAdoptionCall(
            SourceAdoptionCallPhase {
                actor,
                node,
                key,
                request,
                deadline: self.transport.operation_deadline(),
                job_claim: None,
            },
        )));
        waits()
    }
}

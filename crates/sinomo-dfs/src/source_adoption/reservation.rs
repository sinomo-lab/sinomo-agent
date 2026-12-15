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

/// Where a reservation lives: its file system, its source shard and the
/// adopt step's phase id, which names it.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct DfsReservationAddress {
    pub(crate) file_system_id: crate::DfsFileSystemId,
    pub(crate) source_shard_id: crate::DfsMetadataShardId,
    pub(crate) phase_id: String,
}

/// What a move's coordinator asks a source shard's primary to reserve: the
/// reservation's identity. The source reads the family itself, under its
/// shard's admission, and records the head it read.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct DfsSourceFamilyCapture {
    pub(crate) address: DfsReservationAddress,
    pub(crate) coordinator_shard_id: crate::DfsMetadataShardId,
    pub(crate) coordinator_job_id: String,
    pub(crate) binding_digest: String,
    pub(crate) object_id: crate::DfsObjectId,
    pub(crate) source_path: String,
    pub(crate) target_shard_id: crate::DfsMetadataShardId,
    pub(crate) destination: crate::DfsObjectMetadata,
    pub(crate) transfer_id: String,
}

/// A reservation as its source shard's primary holds it: its row while it
/// is Running, whether its coordinator settled it, and the family it
/// reserves, read under the shard's admission, while it fences.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DfsReservationView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) row: Option<Box<crate::DfsNamespaceJobRecord>>,
    #[serde(default)]
    pub(crate) settled: bool,
    /// A capture found no live object of the capture at its source path.
    #[serde(default)]
    pub(crate) absent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) family: Option<Box<DfsCrossShardSourceFamily>>,
}

impl DfsReservationView {
    /// The reservation the row holds.
    pub(crate) fn reservation(
        &self,
    ) -> std::result::Result<Option<&crate::DfsSourceFamilyReservation>, crate::DfsError> {
        self.row
            .as_deref()
            .map(|row| {
                row.source_family_reservation()
                    .ok_or_else(|| crate::DfsError::Metadata {
                        message: "source family reservation row is malformed".into(),
                    })
            })
            .transpose()
    }
}

/// A POSIX-level error as the DFS error a source adoption call answers.
fn posix_dfs_error(error: crate::posix_model::DfsPosixError) -> crate::DfsError {
    match error {
        crate::posix_model::DfsPosixError::Dfs(error) => error,
        crate::posix_model::DfsPosixError::Metadata(error) => error.into(),
        other => crate::DfsError::Metadata {
            message: other.to_string(),
        },
    }
}

/// A fresh scope for one body on `source` that steps the reservation row
/// `job_id`.
fn reservation_scope(
    source: &DfsMetadataShardConfig,
    job_id: &str,
    purpose: &str,
) -> DfsPreparedOperationScope {
    DfsPreparedOperationScope {
        file_system_id: source.file_system_id.clone(),
        shard_id: crate::DfsMetadataShardId::new(source.shard_id.clone()),
        owner_epoch: source.epoch,
        operation_id: format!(
            "source-family-{purpose}:{job_id}:{}",
            sinomo_core::Id::generate()
        ),
    }
}

/// One source adoption request a work hands to its host: the host sends it
/// once the work's lanes and admission have ended and runs the work again
/// with its answer.
#[derive(Debug)]
pub(crate) struct SourceAdoptionCallPhase {
    pub(crate) actor: Arc<DfsSourceAdoptionActor>,
    /// The record, as the work read it, of the shard whose primary the call
    /// goes to.
    pub(crate) shard: DfsMetadataShardConfig,
    /// The records, as the work read them, of the other shards the receiver
    /// checks the call against: a coordinator's shard for its reservation
    /// calls, a destination's own shard for its claim or witness. The call
    /// carries the epoch of each of these and of [`Self::shard`] (see
    /// [`DfsSourceAdoptionCall`]). A job step whose call decided nothing
    /// runs again once this node's publication moves one of those shards
    /// ([`crate::service_record_follow::DfsFollowedShardRecord`]).
    pub(crate) under: Vec<DfsMetadataShardConfig>,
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
    /// its re-send timer or an event that can end the uncertainty, such as
    /// a publication that moves a shard the call was sent under).
    pub(super) fn dispatch(
        mut self,
    ) -> std::result::Result<CompletedRemoteNamespacePhase, crate::DfsError> {
        let job_claim = self.job_claim.take();
        let node = &self.shard.primary_node_id;
        let answer = if *node == self.actor.node {
            self.actor.handle_rpc(&self.actor.node, self.request)
        } else {
            let call = DfsSourceAdoptionCall {
                stamps: std::iter::once(&self.shard)
                    .chain(&self.under)
                    .map(DfsShardEpochStamp::of)
                    .collect(),
                request: self.request,
            };
            self.actor.call_rpc_before(node, &call, self.deadline)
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
                        self.shard.primary_node_id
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
    pub(crate) fn inspect_adoption(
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

    /// Serve a move's coordinator's call on the reservation `address`
    /// names, at this node as its source shard's current primary, under the
    /// shard's exact mutation admission. Only the current primary of the
    /// reservation's coordinator shard may call: the shard the capture names,
    /// or the one the row records. The answer is the reservation as the call
    /// left it, or the refusal of a step that is no claim given back.
    pub(super) fn coordinator_reservation_call(
        &self,
        caller: &NodeId,
        request: &DfsSourceAdoptionRequest,
    ) -> Result<DfsSourceAdoptionRpcResponse> {
        let (address, coordinator) = match request {
            DfsSourceAdoptionRequest::CaptureReservation { capture } => {
                (&capture.address, Some(&capture.coordinator_shard_id))
            }
            DfsSourceAdoptionRequest::InspectReservation { address }
            | DfsSourceAdoptionRequest::StepReservation { address, .. }
            | DfsSourceAdoptionRequest::CompleteReservation { address, .. }
            | DfsSourceAdoptionRequest::SettleReservation { address } => (address, None),
            _ => return Err(error("not a coordinator's reservation call")),
        };
        let source =
            self.current_shard_record(&address.file_system_id, &address.source_shard_id)?;
        if source.primary_node_id != self.node {
            return Err(error(
                "reservation call is not at the source shard's primary",
            ));
        }
        let fs = address.file_system_id.clone();
        let check_coordinator = |shard_id: &crate::DfsMetadataShardId| -> Result<()> {
            let coordinator = self.current_shard_record(&fs, shard_id)?;
            if &coordinator.primary_node_id != caller {
                return Err(error(
                    "reservation call is not from its coordinator shard's primary",
                ));
            }
            Ok(())
        };
        if let Some(coordinator) = coordinator {
            check_coordinator(coordinator)?;
        }
        let data_dir = sinomo_core::local::SinomoDataDir::new(&self.data_root);
        crate::runtime_host::with_daemon_dfs_exact_shard_service(
            &data_dir,
            &self.runtime,
            &source,
            "source-family-reservation",
            |service| {
                let current = service.source_family_reservation_view(&address.phase_id)?;
                if let Some(row) = current.row.as_deref()
                    && let Some(reservation) = row.source_family_reservation()
                {
                    check_coordinator(&reservation.coordinator_shard_id)
                        .map_err(crate::DfsError::from)?;
                }
                let view = match request {
                    DfsSourceAdoptionRequest::CaptureReservation { capture } => {
                        service.capture_source_family_reservation(&source, capture)
                    }
                    DfsSourceAdoptionRequest::StepReservation { address, next } => {
                        let Some(view) = service.step_source_family_reservation(
                            &source,
                            &address.phase_id,
                            next,
                        )?
                        else {
                            return Ok(DfsSourceAdoptionRpcResponse::ReservationStepRefused);
                        };
                        Ok(view)
                    }
                    DfsSourceAdoptionRequest::CompleteReservation {
                        address,
                        digest,
                        commit,
                    } => service.complete_source_family_reservation(
                        &address.phase_id,
                        digest,
                        commit,
                        0,
                    ),
                    DfsSourceAdoptionRequest::SettleReservation { address } => {
                        service.settle_source_family_reservation(&source, &address.phase_id)
                    }
                    _ => Ok(current),
                };
                view.map(DfsSourceAdoptionRpcResponse::ReservationView)
            },
        )
        .map_err(error)?
        .map_err(error)
    }
}

/// A destination's claim of a source family reservation, which authorizes
/// the one adoption the claim names. It holds what the destination checks
/// the adoption against; no call is made while the adoption is prepared or
/// committed.
pub struct DfsSourceAdoptionWitness {
    pub(crate) reservation: crate::DfsSourceFamilyReservation,
    family: DfsCrossShardSourceFamily,
    binding: crate::DfsSourceAdoptionBinding,
    target_scope: DfsPreparedOperationScope,
    bound_digest: OnceLock<DfsPreparedOperationDigest>,
}

impl std::fmt::Debug for DfsSourceAdoptionWitness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DfsSourceAdoptionWitness")
            .field("phase", &self.reservation.phase_id)
            .field("target", &self.target_scope)
            .finish_non_exhaustive()
    }
}

impl DfsSourceAdoptionWitness {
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

    /// Whether `payload` adopts the entry this witness authorizes.
    pub(crate) fn adopts(&self, payload: &DfsPreparedOperationPayload) -> bool {
        let destination = &self.reservation.destination;
        payload
            .transaction
            .objects
            .iter()
            .any(|object| object == destination)
            || payload.metadata_effects.iter().any(|effect| {
                matches!(effect,
                    crate::DfsPreparedMetadataEffect::PutObject { object } if object == destination)
            })
    }

    pub(crate) fn validate_for<'a>(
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
        // A directory move's root adoption applies its parent counts only
        // under the move's issued participants.
        if let Some(job) = self
            .binding
            .directory_root_job(&self.reservation.destination.file_system_id)
            && let Some(plan) = job
                .directory_move_counts()?
                .and_then(|counts| counts.parent_participants.as_ref())
        {
            plan.validate_for_job(&job)?;
            if plan.phase != crate::DfsParentCountPhase::Issued {
                return Err(error(
                    "parent-bound namespace effects have no durable issuance decision",
                ));
            }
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

    /// `phase_id`'s reservation as this service's primary copy of its source
    /// shard holds it, with the family it reserves while it fences.
    pub(crate) fn source_family_reservation_view(
        &mut self,
        phase_id: &str,
    ) -> std::result::Result<DfsReservationView, crate::DfsError> {
        let job_id = crate::DfsSourceFamilyReservation::job_id_for(phase_id);
        let backend = self
            .metadata_backend
            .as_ref()
            .ok_or_else(|| crate::DfsError::Metadata {
                message: "source family reservation has no metadata backend".into(),
            })?;
        let Some(row) = backend.get_namespace_job(&job_id)? else {
            return Ok(DfsReservationView {
                settled: backend.get_namespace_job_receipt(&job_id)?.is_some(),
                ..Default::default()
            });
        };
        let mut view = DfsReservationView {
            row: Some(Box::new(row)),
            ..Default::default()
        };
        if let Some(reservation) = view.reservation()?.filter(|r| r.fences()).cloned() {
            view.family = Some(Box::new(self.reserved_source_family(&reservation)?));
        }
        Ok(view)
    }

    /// The family `reservation` fences, read from this service's copy of its
    /// source shard: the fence kept it as the reservation captured it.
    pub(crate) fn reserved_source_family(
        &mut self,
        reservation: &crate::DfsSourceFamilyReservation,
    ) -> std::result::Result<DfsCrossShardSourceFamily, crate::DfsError> {
        #[cfg(test)]
        if let Some((root, _)) = self.native_publication_owner_for_observation()
            && let Some(hook) = crate::runtime_host::daemon_dfs_pre_dispatch_test_hook(
                &sinomo_core::local::SinomoDataDir::new(root),
            )
        {
            hook(
                crate::runtime_host::DaemonDfsPreDispatchTestPoint::BeforeReservedSourceRead {
                    job_id: &reservation.coordinator_job_id,
                },
                None,
                None,
            )?;
        }
        let family = self
            .metadata_backend
            .as_mut()
            .ok_or_else(|| crate::DfsError::Metadata {
                message: "reserved family has no metadata backend".into(),
            })?
            .capture_cross_shard_source_family(&reservation.object_id, &reservation.source_path)?;
        if family.source_object != reservation.expected_source
            || crate::metadata_records::source_family_digest(&family)? != reservation.family_digest
        {
            return Err(crate::DfsError::Metadata {
                message: "a reserved family changed under its fence".into(),
            });
        }
        Ok(family)
    }

    /// Reserve the family `capture` names on this service's primary copy of
    /// `source`, in one body that expects the head it read, under the
    /// shard's exact mutation admission the caller holds. A capture already
    /// made answers as it stands.
    pub(crate) fn capture_source_family_reservation(
        &mut self,
        source: &DfsMetadataShardConfig,
        capture: &DfsSourceFamilyCapture,
    ) -> std::result::Result<DfsReservationView, crate::DfsError> {
        self.publish_from_current_rows(|service| {
            let current = service.source_family_reservation_view(&capture.address.phase_id)?;
            if let Some(reservation) = current.reservation()? {
                if reservation.coordinator_shard_id != capture.coordinator_shard_id
                    || reservation.coordinator_job_id != capture.coordinator_job_id
                    || reservation.binding_digest != capture.binding_digest
                    || reservation.object_id != capture.object_id
                    || reservation.source_path != capture.source_path
                    || reservation.target_shard_id != capture.target_shard_id
                    || reservation.destination != capture.destination
                    || reservation.transfer_id != capture.transfer_id
                {
                    return Err(crate::DfsError::Metadata {
                        message: "reservation capture names another move".into(),
                    });
                }
                return Ok(current);
            }
            if current.settled {
                return Ok(current);
            }
            let backend =
                service
                    .metadata_backend
                    .as_mut()
                    .ok_or_else(|| crate::DfsError::Metadata {
                        message: "reservation capture has no metadata backend".into(),
                    })?;
            let family = match backend
                .capture_cross_shard_source_family(&capture.object_id, &capture.source_path)
            {
                Ok(family) => family,
                Err(MetadataBackendError::UnknownObject { .. }) => {
                    return Ok(DfsReservationView {
                        absent: true,
                        ..Default::default()
                    });
                }
                Err(error) => return Err(error.into()),
            };
            let head = family.source_object.clone();
            if head.kind == crate::DfsObjectKind::Tombstone
                || crate::namespace::metadata_path(&head.path)
                    != crate::namespace::metadata_path(&capture.source_path)
            {
                return Ok(DfsReservationView {
                    absent: true,
                    ..Default::default()
                });
            }
            if head.kind != capture.destination.kind
                || head.object_id != capture.destination.object_id
                || head.file_system_id != capture.address.file_system_id
            {
                return Err(crate::DfsError::Metadata {
                    message: "reservation capture names another object than its source holds"
                        .into(),
                });
            }
            let reservation = crate::DfsSourceFamilyReservation {
                phase_id: capture.address.phase_id.clone(),
                coordinator_shard_id: capture.coordinator_shard_id.clone(),
                coordinator_job_id: capture.coordinator_job_id.clone(),
                binding_digest: capture.binding_digest.clone(),
                object_id: capture.object_id.clone(),
                source_path: capture.source_path.clone(),
                expected_source: head.clone(),
                family_digest: crate::metadata_records::source_family_digest(&family)?,
                source_journal_sequence: family.source_journal_sequence,
                target_shard_id: capture.target_shard_id.clone(),
                destination: capture.destination.clone(),
                transfer_id: capture.transfer_id.clone(),
                attempt: 0,
                state: crate::DfsSourceFamilyReservationState::Bound,
            };
            let now = time::OffsetDateTime::now_utc();
            let row = reservation.into_job(now, now);
            service.publish_metadata_effects_on_shard(
                reservation_scope(source, &row.job_id, "capture"),
                vec![crate::DfsNamespaceObjectVersionExpectation {
                    object_id: head.object_id.clone(),
                    expected_version: Some(head.version.clone()),
                }],
                vec![crate::DfsNamespacePathOccupantExpectation {
                    path: head.path.clone(),
                    expected_object_id: Some(head.object_id.clone()),
                }],
                vec![crate::DfsPreparedMetadataEffect::PutNamespaceJob { job: row.clone() }],
            )?;
            Ok(DfsReservationView {
                row: Some(Box::new(row)),
                family: Some(Box::new(family)),
                ..Default::default()
            })
        })
    }

    /// Take `phase_id`'s reservation to `next` on this service's primary
    /// copy of `source`: a claim given back once its adoption proved
    /// inactive, bound again at its next attempt. A claim already given back
    /// answers as it stands. `None` refuses any other step and writes
    /// nothing: a coordinator gives a reservation up only in its own job's
    /// body, on its own shard.
    pub(crate) fn step_source_family_reservation(
        &mut self,
        source: &DfsMetadataShardConfig,
        phase_id: &str,
        next: &crate::DfsSourceFamilyReservation,
    ) -> std::result::Result<Option<DfsReservationView>, crate::DfsError> {
        use crate::DfsSourceFamilyReservationState as State;
        if next.state != State::Bound {
            return Ok(None);
        }
        let view = self.publish_from_current_rows(|service| {
            let current = service.source_family_reservation_view(phase_id)?;
            let (Some(row), Some(reservation)) = (current.row.as_deref(), current.reservation()?)
            else {
                return Err(crate::DfsError::Metadata {
                    message: format!("no running source family reservation for {phase_id}"),
                });
            };
            if reservation == next {
                return Ok(Some(current));
            }
            if !matches!(reservation.state, State::Claimed { .. }) || !reservation.may_become(next)
            {
                return Ok(None);
            }
            let next_row = row.with_source_family_reservation(next.clone());
            service.publish_metadata_effects_on_shard(
                reservation_scope(source, &row.job_id, "step"),
                Vec::new(),
                Vec::new(),
                vec![crate::DfsPreparedMetadataEffect::PutNamespaceJob {
                    job: next_row.clone(),
                }],
            )?;
            let family = current.family.clone().filter(|_| next.fences());
            Ok(Some(DfsReservationView {
                row: Some(Box::new(next_row)),
                family,
                ..Default::default()
            }))
        })?;
        if let Some(view) = &view {
            self.note_reservation_fence_ended(view);
        }
        Ok(view)
    }

    /// Retire the source of `phase_id`'s claimed reservation on this
    /// service's primary copy of its source shard, whose destination
    /// committed the claimed adoption as `digest`, in the body that releases
    /// the reservation: the kernel takes it only from the claimed row, so no
    /// journal cut is pinned. A directory move's root carries its source
    /// parent's count change, `source_parent_delta`. A retirement already
    /// made answers as it stands.
    pub(crate) fn complete_source_family_reservation(
        &mut self,
        phase_id: &str,
        digest: &DfsPreparedOperationDigest,
        commit: &crate::DfsPreparedOperationCommitReference,
        source_parent_delta: i64,
    ) -> std::result::Result<DfsReservationView, crate::DfsError> {
        use crate::DfsSourceFamilyReservationState as State;
        let view = self.publish_from_current_rows(|service| {
            let current = service.source_family_reservation_view(phase_id)?;
            let (Some(row), Some(reservation)) = (current.row.as_deref(), current.reservation()?)
            else {
                return Err(crate::DfsError::Metadata {
                    message: format!("no running source family reservation for {phase_id}"),
                });
            };
            match &reservation.state {
                State::Released {
                    outcome:
                        crate::DfsSourceFamilyReservationOutcome::Committed { digest: done, .. },
                } if done == digest => return Ok(current),
                State::Claimed { target }
                    if crate::metadata_records::commits_claimed_adoption(target, digest) => {}
                _ => {
                    return Err(crate::DfsError::Metadata {
                        message: "source retirement names no adoption its reservation claimed"
                            .into(),
                    });
                }
            }
            let family =
                current
                    .family
                    .as_deref()
                    .cloned()
                    .ok_or_else(|| crate::DfsError::Metadata {
                        message: "a claimed reservation has no reserved family".into(),
                    })?;
            let transfer = (!family.version_pins.is_empty() || !family.pin_transfers.is_empty())
                .then_some(reservation.transfer_id.as_str());
            let mut released = reservation.clone();
            released.state = State::Released {
                outcome: crate::DfsSourceFamilyReservationOutcome::Committed {
                    digest: digest.clone(),
                    commit: commit.clone(),
                },
            };
            let released_row = row.with_source_family_reservation(released);
            service
                .publish_cross_shard_source_eviction(
                    &reservation.destination,
                    &reservation.source_path,
                    &family,
                    transfer,
                    source_parent_delta,
                    released_row.clone(),
                )
                .map_err(posix_dfs_error)?;
            Ok(DfsReservationView {
                row: Some(Box::new(released_row)),
                ..Default::default()
            })
        })?;
        self.note_reservation_fence_ended(&view);
        Ok(view)
    }

    /// Settle `phase_id`'s released reservation on this service's primary
    /// copy of `source`: its row becomes a receipt. A settled one answers as
    /// it stands.
    pub(crate) fn settle_source_family_reservation(
        &mut self,
        source: &DfsMetadataShardConfig,
        phase_id: &str,
    ) -> std::result::Result<DfsReservationView, crate::DfsError> {
        self.publish_from_current_rows(|service| {
            let current = service.source_family_reservation_view(phase_id)?;
            if current.settled {
                return Ok(current);
            }
            let (Some(row), Some(reservation)) = (current.row.as_deref(), current.reservation()?)
            else {
                return Err(crate::DfsError::Metadata {
                    message: format!("no source family reservation for {phase_id}"),
                });
            };
            if reservation.fences() {
                return Err(crate::DfsError::Metadata {
                    message: "a reservation is settled only once released".into(),
                });
            }
            service.publish_metadata_effects_on_shard(
                reservation_scope(source, &row.job_id, "settle"),
                Vec::new(),
                Vec::new(),
                vec![row.source_family_reservation_settlement()?],
            )?;
            Ok(DfsReservationView {
                settled: true,
                ..Default::default()
            })
        })
    }

    /// Writes the fence of the reservation `view` holds refused, and job
    /// steps it refused, may go on once it no longer fences.
    pub(crate) fn note_reservation_fence_ended(&self, view: &DfsReservationView) {
        if let Some(row) = view.row.as_deref()
            && row
                .source_family_reservation()
                .is_some_and(|reservation| !reservation.fences())
        {
            crate::maintenance::guard_waits::reservation_ended(&self.node_id, &row.job_id);
            crate::maintenance::job_claims::note_busy_wait_event(&self.node_id);
        }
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

    /// Hand `request` to the actor of `shard`'s primary to the host, to be
    /// sent once this work's lanes and admission have ended, under `shard`
    /// and the records `under` of the other shards the receiver checks the
    /// request against. The returned error ends this run; the host runs the
    /// work again with the answer under `key`.
    pub(crate) fn yield_source_adoption_call(
        &mut self,
        key: String,
        shard: DfsMetadataShardConfig,
        under: Vec<DfsMetadataShardConfig>,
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
                shard,
                under,
                key,
                request,
                deadline: self.transport.operation_deadline(),
                job_claim: None,
            },
        )));
        waits()
    }
}

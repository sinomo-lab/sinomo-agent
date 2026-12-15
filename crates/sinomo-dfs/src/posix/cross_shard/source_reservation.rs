//! A cross-shard move's custody of the families it moves, kept in rows.
//!
//! The move's coordinator captures each moved object's family into a source
//! family reservation (see [`crate::DfsSourceFamilyReservation`]) on the
//! object's source shard, so every copy of that shard fences the family from
//! then on:
//!
//! - a file move, in the body that creates the job;
//! - a directory move, in the checkpoint of the step that schedules the
//!   object: its start for the root, a scan page for its children, one row
//!   per object the page schedules on the job's own shard;
//! - an object a directory move schedules on another shard, by that shard's
//!   primary in its own body when the object's adopt step first runs.
//!
//! The destination claims the reservation before it prepares the adoption,
//! and the coordinator retires the source in the body that records the
//! reservation released. Each step reads the reservation before any path
//! state, so a coordinator that takes the job over after a loss finishes it
//! from the rows alone:
//!
//! - released as committed: the source is retired, the step is done;
//! - claimed: the destination's adoption chain decides: committed, the
//!   source is retired now; still active, the adoption is sent again;
//!   inactive, the claim is given back and the adoption sent again;
//! - bound: the adoption is sent.
//!
//! A reservation on the job's own shard is read and written by the
//! coordinator itself; one on another shard only through that shard's
//! current primary, whose every answer is the reservation as the call left
//! it.
use super::*;
use crate::source_adoption::{
    DfsReservationAddress, DfsReservationView, DfsSourceAdoptionRequest as Request,
    DfsSourceAdoptionRpcResponse as Response, DfsSourceFamilyCapture,
};
use crate::{
    DfsDirectoryRootBinding, DfsSourceAdoptionBinding, DfsSourceFamilyRef,
    DfsSourceFamilyReservation, DfsSourceFamilyReservationOutcome as Outcome,
    DfsSourceFamilyReservationState as State,
};

/// The reservation of one adopt step on the source shard.
enum StepReservation {
    Row(Box<DfsNamespaceJobRecord>, Box<DfsSourceFamilyReservation>),
    /// The coordinator settled it: the step finished earlier.
    Settled,
}

/// Where an adopt step's reservation lives.
enum Site {
    /// The job's own shard, whose primary is this node.
    Local(crate::DfsMetadataShardConfig),
    /// Another shard, read and written through its current primary, which
    /// checks each call against its record of the source shard and of the
    /// job's own shard, `coordinator`.
    Remote {
        source: crate::DfsMetadataShardConfig,
        coordinator: crate::DfsMetadataShardConfig,
    },
}

impl Site {
    fn shard(&self) -> &crate::DfsMetadataShardConfig {
        match self {
            Self::Local(shard) | Self::Remote { source: shard, .. } => shard,
        }
    }
}

/// An adopt step's reservation as the step reads it.
struct StepView {
    reservation: Option<StepReservation>,
    /// The family a remote reservation reserves, while it fences.
    family: Option<crate::DfsCrossShardSourceFamily>,
    /// A remote capture found no live source object.
    absent: bool,
}

/// An object a directory move's step scheduled: its destination, its source
/// path and the source head the step planned it from.
pub(super) struct ScheduledAdoption {
    pub(super) moved: DfsObjectMetadata,
    pub(super) old_path: String,
    pub(super) source: DfsObjectMetadata,
}

/// How a destination's structured refusal of a reserved adoption leaves
/// its move.
pub(super) enum ReservedRefusal {
    /// The move failed, and gave its unclaimed reservation back in that body.
    Failed,
    /// A directory move whose root was refused withdraws its parent
    /// participants, from the job as it now stands.
    Aborting(DfsNamespaceJobRecord),
    /// The move runs on: a claimed adoption is settled by its step, and a
    /// directory move whose root moved goes only forward.
    RunsOn,
}

/// The parts of `job` the destination checks the adoption of `moved`
/// against: a directory move's root adoption also its count plan.
fn adoption_binding(
    job: &DfsNamespaceJobRecord,
    moved: &DfsObjectMetadata,
    promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
) -> Result<DfsSourceAdoptionBinding> {
    let root = moved.kind == DfsObjectKind::Directory
        && job.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries
        && job
            .target_path
            .as_deref()
            .map(crate::namespace::metadata_path)
            == Some(crate::namespace::metadata_path(&moved.path));
    let directory_root = if root {
        let count_plan = job.directory_move_counts()?.cloned().ok_or_else(|| {
            DfsPosixError::Dfs(DfsError::Metadata {
                message: "directory move root has no count plan".into(),
            })
        })?;
        Some(Box::new(DfsDirectoryRootBinding {
            origin: job.origin.clone(),
            created_at: job.created_at,
            count_plan,
        }))
    } else {
        None
    };
    Ok(DfsSourceAdoptionBinding {
        job_id: job.job_id.clone(),
        job_kind: job.kind.clone(),
        job_root: job.root_path.clone(),
        job_target: job.target_path.clone(),
        promotion_alias: promotion_alias.cloned(),
        directory_root,
    })
}

fn reservation_error(message: &str) -> DfsPosixError {
    DfsPosixError::Dfs(DfsError::Metadata {
        message: message.into(),
    })
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    /// The phase id of `job`'s adopt step for the object `object_id` at
    /// `old_path`, which names the step's reservation.
    pub(super) fn adopt_step_phase_id(
        job: &DfsNamespaceJobRecord,
        object_id: &DfsObjectId,
        old_path: &str,
    ) -> String {
        Self::cross_shard_job_phase_operation_id(
            job,
            &format!("adopt-object-family\0{object_id}\0{old_path}"),
        )
    }

    /// The reservation of `job`'s adopt step of `moved` from `old_path`,
    /// Bound: nothing is published.
    fn bound_reservation(
        &mut self,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
        family: &crate::DfsCrossShardSourceFamily,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<DfsSourceFamilyReservation> {
        let fs = job.file_system_id.clone();
        let [job_shard] = self
            .namespace_shards_for_exact_paths(&fs, [job.root_path.as_str()])?
            .try_into()
            .map_err(|_| reservation_error("move job has no exact shard"))?;
        let [target_shard] = self
            .namespace_shards_for_exact_paths(&fs, [moved.path.as_str()])?
            .try_into()
            .map_err(|_| reservation_error("moved object's destination has no exact shard"))?;
        Ok(DfsSourceFamilyReservation {
            phase_id: Self::adopt_step_phase_id(job, &moved.object_id, old_path),
            coordinator_shard_id: DfsMetadataShardId::new(job_shard.shard_id.clone()),
            coordinator_job_id: job.job_id.clone(),
            binding_digest: adoption_binding(job, moved, promotion_alias)?.digest()?,
            object_id: moved.object_id.clone(),
            source_path: old_path.to_owned(),
            expected_source: family.source_object.clone(),
            family_digest: crate::metadata_records::source_family_digest(family)?,
            source_journal_sequence: family.source_journal_sequence,
            target_shard_id: DfsMetadataShardId::new(target_shard.shard_id.clone()),
            destination: moved.clone(),
            transfer_id: crate::protocol::cross_shard_pin_transfer_id(moved, old_path)?,
            attempt: 0,
            state: State::Bound,
        })
    }

    /// Persist the new job of a cross-shard file move with the reservation
    /// of the family it moves, in one body on the source shard, which is the
    /// job's: the family is read under the same hold of the shard's
    /// admission as the body's prepare, the body expects the source head the
    /// move planned from, and the kernel refuses it if the family it reads
    /// then differs.
    pub(super) fn persist_reserved_file_move_job(
        &mut self,
        job: &DfsNamespaceJobRecord,
        source: &DfsObjectMetadata,
        moved: &DfsObjectMetadata,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<()> {
        let old_path = normalize_posix_path(&job.root_path)?;
        if !matches!(self.reservation_site(job, &old_path)?, Site::Local(_)) {
            return Err(reservation_error(
                "file move source is not on its job's shard at this primary",
            ));
        }
        self.persist_namespace_job_with(job, |service| {
            let family = service
                .metadata_backend
                .as_mut()
                .ok_or_else(|| reservation_error("file move reservation has no metadata backend"))?
                .capture_cross_shard_source_family(&source.object_id, &old_path)
                .map_err(|error| match error {
                    crate::MetadataBackendError::UnknownObject { .. } => DfsPosixError::NotFound {
                        path: old_path.clone(),
                    },
                    error => error.into(),
                })?;
            if family.source_object != *source {
                return Err(DfsPosixError::Dfs(DfsError::Busy {
                    path: old_path.clone(),
                }));
            }
            let reservation =
                service.bound_reservation(job, moved, &old_path, &family, promotion_alias)?;
            Ok(super::super::jobs::DfsJobBodyExtras {
                effects: vec![crate::DfsPreparedMetadataEffect::PutNamespaceJob {
                    job: reservation.into_job(job.created_at, job.updated_at),
                }],
                expected_objects: vec![DfsNamespaceObjectVersionExpectation {
                    object_id: source.object_id.clone(),
                    expected_version: Some(source.version.clone()),
                }],
                expected_paths: vec![DfsNamespacePathOccupantExpectation {
                    path: old_path.clone(),
                    expected_object_id: Some(source.object_id.clone()),
                }],
            })
        })
    }

    /// The reservations of the objects a directory move's step scheduled
    /// on the job's own shard, as further effects of the step's checkpoint:
    /// each family is read under the checkpoint's hold of the shard's
    /// admission, and the body expects each head the step planned from. An
    /// object on another shard is reserved by that shard's primary when its
    /// adopt step first runs.
    pub(super) fn reserve_scheduled_families(
        &mut self,
        job: &DfsNamespaceJobRecord,
        scheduled: &[ScheduledAdoption],
    ) -> Result<super::super::jobs::DfsJobBodyExtras> {
        let mut extras = super::super::jobs::DfsJobBodyExtras::default();
        for child in scheduled {
            let old_path = normalize_posix_path(&child.old_path)?;
            if !matches!(self.reservation_site(job, &old_path)?, Site::Local(_)) {
                continue;
            }
            let phase_id = Self::adopt_step_phase_id(job, &child.moved.object_id, &old_path);
            if self.adopt_step_reservation(&phase_id)?.is_some() {
                continue;
            }
            let family = match self
                .metadata_backend
                .as_mut()
                .ok_or_else(|| reservation_error("move reservation has no metadata backend"))?
                .capture_cross_shard_source_family(&child.moved.object_id, &old_path)
            {
                Ok(family) => family,
                // Gone since the step read it: its adopt step finds it gone.
                Err(crate::MetadataBackendError::UnknownObject { .. }) => continue,
                Err(error) => return Err(error.into()),
            };
            if family.source_object != child.source {
                return Err(DfsPosixError::Dfs(DfsError::Busy { path: old_path }));
            }
            let reservation =
                self.bound_reservation(job, &child.moved, &old_path, &family, None)?;
            extras
                .effects
                .push(crate::DfsPreparedMetadataEffect::PutNamespaceJob {
                    job: reservation.into_job(job.updated_at, job.updated_at),
                });
            extras
                .expected_objects
                .push(DfsNamespaceObjectVersionExpectation {
                    object_id: child.source.object_id.clone(),
                    expected_version: Some(child.source.version.clone()),
                });
            extras
                .expected_paths
                .push(DfsNamespacePathOccupantExpectation {
                    path: old_path,
                    expected_object_id: Some(child.source.object_id.clone()),
                });
        }
        Ok(extras)
    }

    /// Where the reservation of `job`'s adopt step from `old_path` lives.
    fn reservation_site(&mut self, job: &DfsNamespaceJobRecord, old_path: &str) -> Result<Site> {
        let fs = job.file_system_id.clone();
        let [source] = self
            .namespace_shards_for_exact_paths(&fs, [old_path])?
            .try_into()
            .map_err(|_| reservation_error("moved object's source has no exact shard"))?;
        let [job_shard] = self
            .namespace_shards_for_exact_paths(&fs, [job.root_path.as_str()])?
            .try_into()
            .map_err(|_| reservation_error("move job has no exact shard"))?;
        Ok(
            if source.shard_id == job_shard.shard_id && source.primary_node_id == self.node_id {
                Site::Local(source)
            } else {
                Site::Remote {
                    source,
                    coordinator: job_shard,
                }
            },
        )
    }

    /// The reservation of the adopt step `phase_id` on this node's copy of
    /// its source shard, the job's, if the step has one.
    fn adopt_step_reservation(&self, phase_id: &str) -> Result<Option<StepReservation>> {
        let job_id = DfsSourceFamilyReservation::job_id_for(phase_id);
        let backend = self
            .metadata_backend
            .as_ref()
            .ok_or_else(|| reservation_error("adopt step has no metadata backend"))?;
        if let Some(row) = backend.get_namespace_job(&job_id)? {
            let reservation = row
                .source_family_reservation()
                .cloned()
                .ok_or_else(|| reservation_error("source family reservation row is malformed"))?;
            return Ok(Some(StepReservation::Row(
                Box::new(row),
                Box::new(reservation),
            )));
        }
        Ok(backend
            .get_namespace_job_receipt(&job_id)?
            .map(|_| StepReservation::Settled))
    }

    /// The key under which the answers of the calls on the remote
    /// reservation `phase_id` come back: each is the reservation as the
    /// call left it.
    fn remote_reservation_key(&self, phase_id: &str) -> String {
        self.source_adoption_call_key(&format!("reservation|{phase_id}"))
    }

    /// Hand `request` to the actor of `shard`'s primary to the host, as the
    /// step's yield, sent under `shard` and the records `under` (see
    /// [`Self::yield_source_adoption_call`]): the step's run ends, and the
    /// host runs the job again with the answer under `key`.
    fn yield_step_call(
        &mut self,
        key: String,
        shard: &crate::DfsMetadataShardConfig,
        under: Vec<crate::DfsMetadataShardConfig>,
        request: Request,
    ) -> DfsPosixError {
        let error = self.yield_source_adoption_call(key, shard.clone(), under, request);
        if self.remote_namespace_phase.is_some() {
            // The step's job is durable: a request that runs it stays pending
            // across the yield, and its driver takes the yield to its host as
            // the step's undecided outcome.
            self.namespace_execution.record_job();
            return DfsPosixError::Dfs(DfsError::Distributed {
                message: error.to_string(),
            });
        }
        DfsPosixError::Dfs(error)
    }

    /// Hand `request` on a remote reservation at `source` to the host, sent
    /// under the source's and the job's shard (`coordinator`) records: the
    /// step runs again with the reservation as the call left it.
    fn call_remote_reservation(
        &mut self,
        phase_id: &str,
        source: &crate::DfsMetadataShardConfig,
        coordinator: &crate::DfsMetadataShardConfig,
        request: Request,
    ) -> DfsPosixError {
        let key = self.remote_reservation_key(phase_id);
        self.yield_step_call(key, source, vec![coordinator.clone()], request)
    }

    fn reservation_address(
        source: &crate::DfsMetadataShardConfig,
        phase_id: &str,
    ) -> DfsReservationAddress {
        DfsReservationAddress {
            file_system_id: source.file_system_id.clone(),
            source_shard_id: DfsMetadataShardId::new(source.shard_id.clone()),
            phase_id: phase_id.to_owned(),
        }
    }

    /// The reservation of the adopt step `phase_id` where it lives: read
    /// here for the job's own shard; for another shard, the answer of the
    /// last call on it, or, with none, an inspection handed to the host.
    fn step_view(&mut self, site: &Site, phase_id: &str) -> Result<StepView> {
        let (source, coordinator) = match site {
            Site::Local(_) => {
                return Ok(StepView {
                    reservation: self.adopt_step_reservation(phase_id)?,
                    family: None,
                    absent: false,
                });
            }
            Site::Remote {
                source,
                coordinator,
            } => (source, coordinator),
        };
        let key = self.remote_reservation_key(phase_id);
        let view: DfsReservationView = match self.take_source_adoption_answer(&key) {
            Some(Ok(Response::ReservationView(view))) => view,
            Some(Ok(Response::ReservationStepRefused)) => {
                return Err(reservation_error(
                    "the source refused a step that is no claim given back",
                ));
            }
            Some(Ok(_)) => {
                return Err(reservation_error(
                    "reservation call returned another response kind",
                ));
            }
            Some(Err(error)) => return Err(error.into()),
            None => {
                return Err(self.call_remote_reservation(
                    phase_id,
                    source,
                    coordinator,
                    Request::InspectReservation {
                        address: Self::reservation_address(source, phase_id),
                    },
                ));
            }
        };
        let reservation = match (view.reservation()?.cloned(), view.row) {
            (Some(reservation), Some(row)) => {
                if reservation.phase_id != phase_id {
                    return Err(reservation_error(
                        "remote reservation names another adopt step",
                    ));
                }
                Some(StepReservation::Row(row, Box::new(reservation)))
            }
            _ if view.settled => Some(StepReservation::Settled),
            _ => None,
        };
        Ok(StepView {
            reservation,
            family: view.family.map(|family| *family),
            absent: view.absent,
        })
    }

    /// Run `job`'s adopt step of `moved` from its reservation. Reads nothing
    /// of the source or destination path before the reservation.
    pub(super) fn run_reserved_adopt_step(
        &mut self,
        moved: &DfsObjectMetadata,
        old_path: &str,
        job: &DfsNamespaceJobRecord,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<()> {
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, old_path);
        let site = self.reservation_site(job, old_path)?;
        let view = self.step_view(&site, &phase_id)?;
        let mut family = view.family;
        let reservation = match view.reservation {
            Some(StepReservation::Settled) => {
                self.completed_remote_namespace_phases.remove(&phase_id);
                return Ok(());
            }
            Some(StepReservation::Row(_, reservation)) => *reservation,
            None if view.absent => {
                return Err(DfsPosixError::NotFound {
                    path: old_path.to_owned(),
                });
            }
            None => {
                let (reservation, captured) =
                    self.capture_step_reservation(&site, job, moved, old_path, promotion_alias)?;
                family = Some(captured);
                reservation
            }
        };
        if let Some(outcome) = self.completed_remote_namespace_phases.remove(&phase_id) {
            // The adoption's answer was taken; its reservation decides.
            self.note_remote_job_answer(
                &phase_id,
                crate::maintenance::phase_resends::answer_is_busy(&outcome.result),
            );
            if let crate::DfsNamespaceResult::Rejected {
                reason,
                posix_error,
                ..
            } = outcome.result
            {
                return Err(crate::posix_model::posix_error_for_namespace_rejection(
                    reason,
                    posix_error,
                ));
            }
        }
        match &reservation.state {
            State::Released {
                outcome: Outcome::Committed { .. },
            } => {
                // Whether the retirement named the transfer is not known
                // here: finalizing one the destination does not hold changes
                // nothing.
                self.finish_reserved_adoption(moved, old_path, job, Some(&reservation.transfer_id))
            }
            // Only the job's own bodies give a family back, on its own
            // shard: a remote source takes no such step.
            State::Released {
                outcome: Outcome::Cancelled,
            } if matches!(site, Site::Local(_)) => Err(DfsPosixError::Conflict {
                path: old_path.to_owned(),
                reason: "the move gave its source family back".into(),
            }),
            State::Released {
                outcome: Outcome::Cancelled,
            } => Err(reservation_error(
                "a remote reservation was given back, which no coordinator does",
            )),
            State::Claimed { target } => {
                match self.inspect_claimed_adoption(&reservation, target, moved)? {
                    crate::source_adoption::DfsSourceAdoptionOutcome::Committed {
                        digest,
                        commit,
                    } => {
                        if !crate::metadata_records::commits_claimed_adoption(target, &digest) {
                            return Err(reservation_error(
                                "destination committed another adoption than it claimed",
                            ));
                        }
                        self.complete_reserved_adoption(
                            &site,
                            moved,
                            old_path,
                            job,
                            &reservation,
                            digest,
                            commit,
                        )
                    }
                    crate::source_adoption::DfsSourceAdoptionOutcome::Active => self
                        .send_reserved_adoption(
                            &site,
                            moved,
                            old_path,
                            job,
                            &reservation,
                            family.as_ref(),
                            promotion_alias,
                        ),
                    crate::source_adoption::DfsSourceAdoptionOutcome::Inactive { .. } => {
                        // The claimed adoption can no longer take effect: the
                        // claim is given back at the next attempt, and the
                        // adoption sent again.
                        let mut bound = reservation.clone();
                        bound.attempt = bound.attempt.saturating_add(1);
                        bound.state = State::Bound;
                        self.step_reservation(&site, &bound)?;
                        self.send_reserved_adoption(
                            &site,
                            moved,
                            old_path,
                            job,
                            &bound,
                            family.as_ref(),
                            promotion_alias,
                        )
                    }
                    crate::source_adoption::DfsSourceAdoptionOutcome::Unavailable => {
                        Err(DfsPosixError::Dfs(DfsError::Distributed {
                            message: format!(
                                "destination of {} cannot settle its claimed adoption yet",
                                moved.object_id
                            ),
                        }))
                    }
                }
            }
            State::Bound => self.send_reserved_adoption(
                &site,
                moved,
                old_path,
                job,
                &reservation,
                family.as_ref(),
                promotion_alias,
            ),
        }
    }

    /// Reserve the family of `job`'s adopt step of `moved` that has no
    /// reservation yet: an object a directory move scheduled on another
    /// shard, through that shard's primary; on the job's own shard, here,
    /// where the step's checkpoint reserves it unless the job predates that.
    fn capture_step_reservation(
        &mut self,
        site: &Site,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<(DfsSourceFamilyReservation, crate::DfsCrossShardSourceFamily)> {
        let fs = job.file_system_id.clone();
        let [job_shard] = self
            .namespace_shards_for_exact_paths(&fs, [job.root_path.as_str()])?
            .try_into()
            .map_err(|_| reservation_error("move job has no exact shard"))?;
        let [target_shard] = self
            .namespace_shards_for_exact_paths(&fs, [moved.path.as_str()])?
            .try_into()
            .map_err(|_| reservation_error("moved object's destination has no exact shard"))?;
        let source = site.shard();
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, old_path);
        let capture = DfsSourceFamilyCapture {
            address: Self::reservation_address(source, &phase_id),
            coordinator_shard_id: DfsMetadataShardId::new(job_shard.shard_id.clone()),
            coordinator_job_id: job.job_id.clone(),
            binding_digest: adoption_binding(job, moved, promotion_alias)?.digest()?,
            object_id: moved.object_id.clone(),
            source_path: old_path.to_owned(),
            target_shard_id: DfsMetadataShardId::new(target_shard.shard_id.clone()),
            destination: moved.clone(),
            transfer_id: crate::protocol::cross_shard_pin_transfer_id(moved, old_path)?,
        };
        let view = match site {
            Site::Remote {
                source,
                coordinator,
            } => {
                return Err(self.call_remote_reservation(
                    &phase_id,
                    source,
                    coordinator,
                    Request::CaptureReservation {
                        capture: Box::new(capture),
                    },
                ));
            }
            Site::Local(source) => {
                let source = source.clone();
                self.capture_source_family_reservation(&source, &capture)?
            }
        };
        if view.absent {
            return Err(DfsPosixError::NotFound {
                path: old_path.to_owned(),
            });
        }
        let reservation = view
            .reservation()?
            .cloned()
            .ok_or_else(|| reservation_error("a capture left no reservation"))?;
        let family = view
            .family
            .ok_or_else(|| reservation_error("a capture left no reserved family"))?;
        Ok((reservation, *family))
    }

    /// The family `reservation` fences, as the step reads it: from this
    /// node's copy of the job's shard, or as the remote source answered.
    fn step_family(
        &mut self,
        site: &Site,
        reservation: &DfsSourceFamilyReservation,
        answered: Option<&crate::DfsCrossShardSourceFamily>,
    ) -> Result<crate::DfsCrossShardSourceFamily> {
        let family = match site {
            Site::Local(_) => self.reserved_source_family(reservation)?,
            Site::Remote { .. } => answered
                .cloned()
                .ok_or_else(|| reservation_error("remote reservation answered no family"))?,
        };
        if family.source_object != reservation.expected_source
            || crate::metadata_records::source_family_digest(&family)? != reservation.family_digest
        {
            return Err(reservation_error(
                "a reserved family changed under its fence",
            ));
        }
        Ok(family)
    }

    /// The outcome the destination's current primary gives for the
    /// adoption chain `target` names, through the host with this step's
    /// lanes released.
    fn inspect_claimed_adoption(
        &mut self,
        reservation: &DfsSourceFamilyReservation,
        target: &crate::DfsPreparedOperationScope,
        moved: &DfsObjectMetadata,
    ) -> Result<crate::source_adoption::DfsSourceAdoptionOutcome> {
        let key = self.source_adoption_call_key(&format!(
            "inspect|{}|{}|{}",
            reservation.phase_id, reservation.attempt, target.owner_epoch
        ));
        match self.take_source_adoption_answer(&key) {
            Some(Ok(Response::AdoptionOutcome { outcome })) => Ok(outcome),
            Some(Ok(_)) => Err(reservation_error(
                "adoption inspection returned another response kind",
            )),
            Some(Err(error)) => Err(error.into()),
            None => {
                let [shard] = self
                    .namespace_shards_for_exact_paths(&moved.file_system_id, [moved.path.as_str()])?
                    .try_into()
                    .map_err(|_| {
                        reservation_error("claimed adoption has no exact destination shard")
                    })?;
                if shard.shard_id != target.shard_id.0 {
                    return Err(reservation_error(
                        "claimed adoption's destination moved to another shard",
                    ));
                }
                Err(self.yield_step_call(
                    key,
                    &shard,
                    Vec::new(),
                    Request::InspectAdoption {
                        target_scope: target.clone(),
                    },
                ))
            }
        }
    }

    /// Take the reservation to `next`, where it lives: a claim given back. A remote step hands its call to the host.
    fn step_reservation(&mut self, site: &Site, next: &DfsSourceFamilyReservation) -> Result<()> {
        match site {
            Site::Local(source) => {
                let source = source.clone();
                self.step_source_family_reservation(&source, &next.phase_id, next)?
                    .ok_or_else(|| {
                        reservation_error("the reservation takes no such claim given back")
                    })?;
                Ok(())
            }
            Site::Remote {
                source,
                coordinator,
            } => Err(self.call_remote_reservation(
                &next.phase_id,
                source,
                coordinator,
                Request::StepReservation {
                    address: Self::reservation_address(source, &next.phase_id),
                    next: Box::new(next.clone()),
                },
            )),
        }
    }

    /// Send the adoption of `reservation`'s family to the destination's
    /// current primary, as the job's adopt phase. The fence has kept that
    /// family as the reservation captured it.
    #[allow(clippy::too_many_arguments)]
    fn send_reserved_adoption(
        &mut self,
        site: &Site,
        moved: &DfsObjectMetadata,
        old_path: &str,
        job: &DfsNamespaceJobRecord,
        reservation: &DfsSourceFamilyReservation,
        answered: Option<&crate::DfsCrossShardSourceFamily>,
        promotion_alias: Option<&DfsNamespaceObjectPrecondition>,
    ) -> Result<()> {
        let family = self.step_family(site, reservation, answered)?;
        let [target_shard] = self
            .namespace_shards_for_exact_paths(&moved.file_system_id, [moved.path.as_str()])?
            .try_into()
            .map_err(|_| reservation_error("reserved adoption has no exact destination shard"))?;
        let source = DfsSourceFamilyRef {
            phase_id: reservation.phase_id.clone(),
            source_shard_id: DfsMetadataShardId::new(site.shard().shard_id.clone()),
            expected_source: reservation.expected_source.clone(),
            family_digest: reservation.family_digest.clone(),
            binding: adoption_binding(job, moved, promotion_alias)?,
        };
        let operation =
            self.adoption_operation_for_family(moved, old_path, &family, Box::new(source))?;
        self.route_cross_shard_job_phase_with_result(
            job,
            &format!("adopt-object-family\0{}\0{old_path}", moved.object_id),
            target_shard.primary_node_id,
            operation,
        )?;
        // The answer comes back to the step's next run, which reads the
        // reservation the destination claimed.
        Err(DfsPosixError::Dfs(DfsError::Distributed {
            message: "reserved adoption answered; the step reads its reservation again".into(),
        }))
    }

    /// Retire the source of `reservation`'s family, which the destination
    /// committed the adoption of as `digest`, in the body that records the
    /// reservation released, where it lives: the kernel takes it only from
    /// the claimed row. A directory move's root carries its source parent's
    /// count change.
    #[allow(clippy::too_many_arguments)]
    fn complete_reserved_adoption(
        &mut self,
        site: &Site,
        moved: &DfsObjectMetadata,
        old_path: &str,
        job: &DfsNamespaceJobRecord,
        reservation: &DfsSourceFamilyReservation,
        digest: crate::DfsPreparedOperationDigest,
        commit: crate::DfsPreparedOperationCommitReference,
    ) -> Result<()> {
        if let Site::Remote {
            source,
            coordinator,
        } = site
        {
            return Err(self.call_remote_reservation(
                &reservation.phase_id,
                source,
                coordinator,
                Request::CompleteReservation {
                    address: Self::reservation_address(source, &reservation.phase_id),
                    digest,
                    commit,
                },
            ));
        }
        let family = self.step_family(site, reservation, None)?;
        let transfer = (!family.version_pins.is_empty() || !family.pin_transfers.is_empty())
            .then(|| reservation.transfer_id.clone());
        let source_parent_delta = if moved.kind == DfsObjectKind::Directory
            && crate::namespace::metadata_path(&job.root_path)
                == crate::namespace::metadata_path(old_path)
        {
            job.directory_move_counts()?
                .map_or(0, |plan| plan.source_effect_delta(old_path))
        } else {
            0
        };
        self.complete_source_family_reservation(
            &reservation.phase_id,
            &digest,
            &commit,
            source_parent_delta,
        )?;
        self.finish_reserved_adoption(moved, old_path, job, transfer.as_deref())
    }

    /// The source is retired: finalize the pin transfer `transfer` its
    /// retirement may have named at the destination.
    fn finish_reserved_adoption(
        &mut self,
        moved: &DfsObjectMetadata,
        old_path: &str,
        job: &DfsNamespaceJobRecord,
        transfer: Option<&str>,
    ) -> Result<()> {
        let Some(transfer) = transfer else {
            return Ok(());
        };
        self.finalize_cross_shard_pin_transfer(moved, old_path, transfer, job)
    }

    /// The effects that settle the reservation of `job`'s adopt step of
    /// `moved`, once it is released, on the job's own shard: they ride the
    /// checkpoint that records the move complete. A remote one was settled
    /// before (see [`Self::reserved_adoption_retired`]).
    pub(super) fn reserved_adoption_settlement(
        &mut self,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
    ) -> Result<Vec<crate::DfsPreparedMetadataEffect>> {
        let old_path = normalize_posix_path(old_path)?;
        if !matches!(self.reservation_site(job, &old_path)?, Site::Local(_)) {
            return Ok(Vec::new());
        }
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, &old_path);
        match self.adopt_step_reservation(&phase_id)? {
            Some(StepReservation::Row(row, reservation)) if !reservation.fences() => {
                Ok(vec![row.source_family_reservation_settlement()?])
            }
            Some(StepReservation::Row(..)) => Err(reservation_error(
                "a move completes only once its reservation is released",
            )),
            Some(StepReservation::Settled) | None => Ok(Vec::new()),
        }
    }

    /// Whether `job`'s adopt step of `moved` retired its source, by its
    /// reservation. A remote reservation released as committed is settled
    /// here first, through its source shard's primary, so the checkpoint
    /// that records the move complete follows its settlement.
    pub(super) fn reserved_adoption_retired(
        &mut self,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
    ) -> Result<bool> {
        let old_path = normalize_posix_path(old_path)?;
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, &old_path);
        let site = self.reservation_site(job, &old_path)?;
        let view = self.step_view(&site, &phase_id)?;
        match (view.reservation, &site) {
            (Some(StepReservation::Settled), _) => Ok(true),
            (Some(StepReservation::Row(_, reservation)), Site::Local(_)) => Ok(matches!(
                reservation.state,
                State::Released {
                    outcome: Outcome::Committed { .. }
                }
            )),
            (
                Some(StepReservation::Row(_, reservation)),
                Site::Remote {
                    source,
                    coordinator,
                },
            ) if matches!(
                    reservation.state,
                    State::Released {
                        outcome: Outcome::Committed { .. }
                    }
                ) =>
            {
                Err(self.call_remote_reservation(
                    &phase_id,
                    source,
                    coordinator,
                    Request::SettleReservation {
                        address: Self::reservation_address(source, &phase_id),
                    },
                ))
            }
            _ => Ok(false),
        }
    }

    /// The destination refused `job`'s reserved adoption of `moved` with a
    /// structured error. A reservation no destination claimed is given back
    /// in the body that ends the move's attempt, and settled with it: a file
    /// move fails, a directory move whose root was refused fails or, with
    /// parent participants, withdraws them. A claimed one, and any child of a
    /// directory move, leaves the move running.
    pub(super) fn refuse_reserved_adoption(
        &mut self,
        job: &DfsNamespaceJobRecord,
        moved: &DfsObjectMetadata,
        old_path: &str,
        reason: String,
    ) -> Result<ReservedRefusal> {
        let old_path = normalize_posix_path(old_path)?;
        if !matches!(self.reservation_site(job, &old_path)?, Site::Local(_)) {
            return Ok(ReservedRefusal::RunsOn);
        }
        let phase_id = Self::adopt_step_phase_id(job, &moved.object_id, &old_path);
        let (row, reservation) = match self.adopt_step_reservation(&phase_id)? {
            Some(StepReservation::Row(row, reservation)) => (*row, *reservation),
            Some(StepReservation::Settled) | None => return Ok(ReservedRefusal::RunsOn),
        };
        // A destination checks an adoption before it claims the reservation,
        // so a refusal leaves it bound. A claimed one keeps the job running:
        // its step reads the claimed adoption's outcome, gives an inactive
        // claim back and sends the adoption again, whose refusal then finds
        // the reservation bound.
        if reservation.state != State::Bound {
            return Ok(ReservedRefusal::RunsOn);
        }
        let durable = self
            .namespace_job(&job.job_id)?
            .ok_or_else(|| reservation_error("refused adoption lost its durable job"))?;
        let directory = job.kind == DfsNamespaceJobKind::RenameDirectoryAcrossShardPrimaries;
        let root = durable.pending_directory_root_adoption() == Some(moved);
        if directory && !root {
            return Ok(ReservedRefusal::RunsOn);
        }
        let mut cancelled = reservation.clone();
        cancelled.state = State::Released {
            outcome: Outcome::Cancelled,
        };
        let released_row = row.with_source_family_reservation(cancelled);
        let effects = vec![
            released_row.source_family_reservation_settlement()?,
            crate::DfsPreparedMetadataEffect::PutNamespaceJob { job: released_row },
        ];
        let refusal = if root && durable.initial_directory_root_adoption().is_some() {
            let mut aborting = durable;
            self.begin_parent_count_abort_with(
                &mut aborting,
                crate::DfsParentCountRejection::RootAdoptionRejected,
                effects,
            )?;
            ReservedRefusal::Aborting(aborting)
        } else {
            let mut failed = if root { durable } else { job.clone() };
            failed.status = DfsNamespaceJobStatus::Failed;
            failed.failure_reason = Some(reason);
            failed.updated_at = time::OffsetDateTime::now_utc();
            self.persist_namespace_job_with(&failed, |_| {
                Ok(super::super::jobs::DfsJobBodyExtras {
                    effects,
                    ..Default::default()
                })
            })?;
            ReservedRefusal::Failed
        };
        crate::maintenance::guard_waits::reservation_ended(&self.node_id, &row.job_id);
        crate::maintenance::job_claims::note_busy_wait_event(&self.node_id);
        Ok(refusal)
    }

    /// The effects that end the reservations of the adopt steps among
    /// `frames`, which a failing move drops, on the job's own shard, in the
    /// body that drops them: a bound one is given back and settled, a
    /// released one settled. A claimed one refuses the failure: its step
    /// settles the claimed adoption first. Returns the effects and the
    /// reservation rows whose fence they end.
    pub(super) fn dropped_reservation_effects(
        &mut self,
        job: &DfsNamespaceJobRecord,
        frames: &[DfsNamespaceJobFrame],
    ) -> Result<(Vec<crate::DfsPreparedMetadataEffect>, Vec<String>)> {
        let mut effects = Vec::new();
        let mut ended = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for frame in frames {
            let (DfsNamespaceJobFrame::CrossShardAdopt {
                moved_object,
                old_path,
                ..
            }
            | DfsNamespaceJobFrame::CrossShardComplete {
                moved_object,
                old_path,
            }) = frame
            else {
                continue;
            };
            let old_path = normalize_posix_path(old_path)?;
            if !matches!(self.reservation_site(job, &old_path)?, Site::Local(_)) {
                continue;
            }
            let phase_id = Self::adopt_step_phase_id(job, &moved_object.object_id, &old_path);
            if !seen.insert(phase_id.clone()) {
                continue;
            }
            let Some(StepReservation::Row(row, reservation)) =
                self.adopt_step_reservation(&phase_id)?
            else {
                continue;
            };
            match &reservation.state {
                State::Bound => {
                    let mut cancelled = (*reservation).clone();
                    cancelled.state = State::Released {
                        outcome: Outcome::Cancelled,
                    };
                    let released = row.with_source_family_reservation(cancelled);
                    effects.push(released.source_family_reservation_settlement()?);
                    effects
                        .push(crate::DfsPreparedMetadataEffect::PutNamespaceJob { job: released });
                    ended.push(row.job_id.clone());
                }
                State::Released { .. } => {
                    effects.push(row.source_family_reservation_settlement()?);
                }
                State::Claimed { .. } => {
                    return Err(DfsPosixError::Dfs(DfsError::Distributed {
                        message: format!(
                            "move of {} settles its claimed adoption before the move ends",
                            moved_object.object_id
                        ),
                    }));
                }
            }
        }
        Ok((effects, ended))
    }

    /// The fences of the reservation rows `ended` ended: writes and job
    /// steps they refused may go on.
    pub(super) fn note_reservations_ended(&self, ended: &[String]) {
        for job_id in ended {
            crate::maintenance::guard_waits::reservation_ended(&self.node_id, job_id);
        }
        if !ended.is_empty() {
            crate::maintenance::job_claims::note_busy_wait_event(&self.node_id);
        }
    }

    /// At the destination: claim the reservation of the adoption being
    /// served, through the host with this request's lanes released, and
    /// bind the claim for the adoption's prepare and commit. A served
    /// adoption with no reservation does nothing here.
    pub(crate) fn claim_reserved_source_family(
        &mut self,
        object: &DfsObjectMetadata,
    ) -> Result<()> {
        self.bind_reserved_source_family(object).map(drop)
    }

    /// At the destination, before the served adoption is planned: a prepare
    /// of it this shard holds and has not committed, from an earlier epoch
    /// whose primary was lost or from this one, is recovered under the
    /// source's claim of it. The adoption is then answered from what that
    /// recovery committed: a re-sent adoption is never planned again over
    /// its own prepare.
    pub(crate) fn recover_reserved_adoption(&mut self, object: &DfsObjectMetadata) -> Result<()> {
        if self.source_adoption.reservation().is_none() {
            return Ok(());
        }
        let Some(record) = self.earlier_reserved_adoption_prepare(object, true)? else {
            return Ok(());
        };
        // The claim of an earlier epoch is read; this epoch's own is claimed
        // again, which changes nothing.
        self.bind_reserved_source_family(object)?;
        // The chain's live prepare: the original, or the replacement a later
        // epoch prepared from it and did not commit.
        let current_epoch = self
            .namespace_shards_for_exact_paths(&object.file_system_id, [object.path.as_str()])?
            .into_iter()
            .next()
            .map(|shard| shard.epoch)
            .unwrap_or(record.digest.owner_epoch);
        let mut live = (record.status == crate::DfsPreparedOperationStatus::Prepared)
            .then_some(record.clone());
        if live.is_none()
            && let Some(backend) = self.metadata_backend.as_ref()
        {
            let mut parent = record.digest.operation_id.clone();
            for epoch in record.digest.owner_epoch.saturating_add(1)..=current_epoch {
                let replacement = format!("recover:{parent}:{epoch}");
                if let Some(found) = backend.prepared_operation_record(&replacement)? {
                    if found.status == crate::DfsPreparedOperationStatus::Prepared {
                        live = Some(found);
                        break;
                    }
                    parent = replacement;
                }
            }
        }
        if let Some(live) = live {
            self.recover_one_prepared_operation(live)?;
        }
        Ok(())
    }

    /// The prepare of the adoption of `object` this shard holds from an
    /// earlier epoch of its shard, or from this one with `include_current`,
    /// live or superseded by a replacement.
    fn earlier_reserved_adoption_prepare(
        &mut self,
        object: &DfsObjectMetadata,
        include_current: bool,
    ) -> Result<Option<crate::DfsPreparedOperationRecord>> {
        let Some(shard) = self
            .namespace_shards_for_exact_paths(&object.file_system_id, [object.path.as_str()])?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        let shard_id = DfsMetadataShardId::new(shard.shard_id.clone());
        Ok(self
            .metadata_backend
            .as_ref()
            .map(|backend| {
                backend.prepared_operation_record(&crate::metadata_records::adoption_operation_id(
                    object,
                ))
            })
            .transpose()?
            .flatten()
            .filter(|record| {
                record.digest.shard_id == shard_id
                    && (record.digest.owner_epoch < shard.epoch
                        || (include_current && record.digest.owner_epoch == shard.epoch))
                    && matches!(
                        record.status,
                        crate::DfsPreparedOperationStatus::Prepared
                            | crate::DfsPreparedOperationStatus::Superseded
                    )
            }))
    }

    /// Bind the claim of the reservation the served adoption adopts, through
    /// the host with this request's lanes released: a claim at this epoch,
    /// or, when this shard holds the adoption prepared at an earlier epoch,
    /// that epoch's claim read from the source. Returns that earlier prepare.
    fn bind_reserved_source_family(
        &mut self,
        object: &DfsObjectMetadata,
    ) -> Result<Option<crate::DfsPreparedOperationRecord>> {
        let Some(source) = self.source_adoption.reservation() else {
            return Ok(None);
        };
        let fs = object.file_system_id.clone();
        let [shard] = self
            .namespace_shards_for_exact_paths(&fs, [object.path.as_str()])?
            .try_into()
            .map_err(|_| reservation_error("reserved adoption has no exact destination shard"))?;
        if shard.primary_node_id != self.node_id {
            return Err(DfsPosixError::Dfs(DfsError::StaleOwnerEpoch {
                file_system_id: fs,
                local_node_id: self.node_id.clone(),
                primary_node_id: shard.primary_node_id,
                epoch: shard.epoch,
            }));
        }
        let mut scope = crate::DfsPreparedOperationScope {
            file_system_id: fs.clone(),
            shard_id: DfsMetadataShardId::new(shard.shard_id.clone()),
            owner_epoch: shard.epoch,
            operation_id: crate::metadata_records::adoption_operation_id(object),
        };
        // This shard may hold the adoption prepared at an earlier epoch,
        // whose primary claimed the reservation for it: that prepare is
        // recovered under its claim, read from the source, not claimed again.
        let earlier = self.earlier_reserved_adoption_prepare(object, false)?;
        let witness = earlier.is_some();
        if let Some(record) = &earlier {
            scope.owner_epoch = record.digest.owner_epoch;
        }
        let key = self.source_adoption_call_key(&format!(
            "{}|{}|{}",
            if witness { "witness" } else { "claim" },
            source.phase_id,
            scope.owner_epoch
        ));
        let answer = self.answered_source_adoption_calls.get(&key).cloned();
        match answer {
            Some(Ok(Response::ReservationClaimed {
                reservation,
                family,
            })) => {
                if reservation.destination != *object {
                    return Err(reservation_error(
                        "claimed reservation names another destination",
                    ));
                }
                let witness =
                    crate::DfsSourceAdoptionWitness::new(*reservation, *family, &source, scope)?;
                self.source_adoption
                    .bind_reservation(std::sync::Arc::new(witness))
                    .map_err(DfsPosixError::from)?;
                Ok(earlier)
            }
            Some(Ok(_)) => Err(reservation_error(
                "reservation claim returned another response kind",
            )),
            Some(Err(error)) => {
                self.answered_source_adoption_calls.remove(&key);
                Err(error.into())
            }
            None => {
                let source_shard = self
                    .metadata_shard_config_snapshot(&fs)?
                    .unwrap_or_default()
                    .into_iter()
                    .find(|shard| shard.shard_id == source.source_shard_id.0)
                    .ok_or_else(|| {
                        reservation_error("reserved adoption's source shard has no record here")
                    })?;
                let request = if witness {
                    Request::WitnessReservation {
                        phase_id: source.phase_id.clone(),
                        source_shard_id: source.source_shard_id.clone(),
                        target_scope: scope,
                    }
                } else {
                    Request::ClaimReservation {
                        phase_id: source.phase_id.clone(),
                        source_shard_id: source.source_shard_id.clone(),
                        target_scope: scope,
                    }
                };
                // The source checks the call against its records of the
                // source shard and of this shard.
                Err(DfsPosixError::Dfs(self.yield_source_adoption_call(
                    key,
                    source_shard,
                    vec![shard],
                    request,
                )))
            }
        }
    }
}

//! Active namespace execution and its durability evidence have one lifetime.

use super::{DfsNamespaceOperationContext, DfsNamespaceRequestRecord};
use crate::{DfsFileSystemId, DfsObjectId, DfsObjectMetadata, DfsVersion};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Observations made while constructing a namespace mutation, before any
/// configuration/authority work can refresh the backend. These are comparison
/// predicates, not authority. The existing prepare certificate still authorizes
/// publication and the backend still validates them atomically.
#[derive(Clone, Debug, Default)]
pub(crate) struct NamespaceReadSet {
    pub(crate) objects: BTreeMap<(DfsFileSystemId, DfsObjectId), Option<DfsVersion>>,
    pub(crate) paths: BTreeMap<(DfsFileSystemId, String), Option<DfsObjectId>>,
}

#[derive(Debug, Default)]
struct NamespacePlanningState {
    depth: usize,
    reads: NamespaceReadSet,
    /// Job step claims the operation holds between runs of its jobs: the
    /// claim a completed phase handed back to the run that takes its result,
    /// and one an earlier run kept while its job runs on. The operation's
    /// end releases them (see `maintenance/job_claims.rs`).
    held_job_claims: Vec<crate::maintenance::job_claims::DfsJobStepClaim>,
    /// What this operation's applied mutations left at the paths its caller
    /// is answered at, by normalized path. A separately planned phase starts
    /// without them; what it records answers the operation it runs in, and
    /// goes with it when it runs outside one.
    answers: BTreeMap<String, crate::DfsNamespaceAnswerEntry>,
}

impl NamespaceReadSet {
    /// Freeze original observations into a durable job before yielding. Only
    /// a genuinely absent physical identity may be newly observed here; an
    /// existing replacement must retain its producer's original observation.
    pub(crate) fn bind_recorded_expectations(
        &self,
        file_system_id: &DfsFileSystemId,
        objects: &mut [crate::DfsNamespaceObjectVersionExpectation],
        paths: &mut [crate::DfsNamespacePathOccupantExpectation],
    ) -> Result<(), crate::DfsError> {
        for expected in objects {
            match self
                .objects
                .get(&(file_system_id.clone(), expected.object_id.clone()))
            {
                Some(original) => expected.expected_version = original.clone(),
                None if expected.expected_version.is_none() => {}
                None => {
                    return Err(crate::DfsError::Metadata {
                        message: format!(
                            "durable namespace frame has no original object observation: {}",
                            expected.object_id
                        ),
                    });
                }
            }
        }
        for expected in paths {
            let path = crate::namespace::metadata_path(&expected.path);
            match self.paths.get(&(file_system_id.clone(), path)) {
                Some(original) => expected.expected_object_id = original.clone(),
                None if expected.expected_object_id.is_none() => {}
                None => {
                    return Err(crate::DfsError::Metadata {
                        message: format!(
                            "durable namespace frame has no original path observation: {}",
                            expected.path
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    pub(crate) fn bind_expectations(
        &self,
        file_system_id: &DfsFileSystemId,
        objects: &mut [crate::DfsNamespaceObjectVersionExpectation],
        paths: &mut [crate::DfsNamespacePathOccupantExpectation],
    ) {
        for expected in objects {
            expected.expected_version = self
                .objects
                .get(&(file_system_id.clone(), expected.object_id.clone()))
                .cloned()
                .unwrap_or(None);
        }
        for expected in paths {
            expected.expected_object_id = self
                .paths
                .get(&(
                    file_system_id.clone(),
                    crate::namespace::metadata_path(&expected.path),
                ))
                .cloned()
                .unwrap_or(None);
        }
    }
}

pub(crate) struct NamespacePlanningGuard {
    state: Arc<Mutex<NamespacePlanningState>>,
    suspended: Option<NamespacePlanningState>,
}

impl Drop for NamespacePlanningGuard {
    fn drop(&mut self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Claims an ended operation still holds are released once this
        // state is no longer locked; the claims a separately planned phase
        // still holds go back to the operation it ran in.
        let released = if let Some(suspended) = self.suspended.take() {
            let phase = std::mem::replace(&mut *state, suspended);
            state.held_job_claims.extend(phase.held_job_claims);
            if state.depth > 0 {
                state.answers.extend(phase.answers);
            }
            Vec::new()
        } else {
            state.depth = state.depth.saturating_sub(1);
            if state.depth == 0 {
                state.reads = NamespaceReadSet::default();
                state.answers.clear();
                std::mem::take(&mut state.held_job_claims)
            } else {
                Vec::new()
            }
        };
        drop(state);
        drop(released);
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct NamespaceDurability {
    pub(crate) prepare_recorded: bool,
    pub(crate) job_recorded: bool,
}

#[derive(Debug, Default)]
pub(crate) struct DfsNamespaceExecution {
    pub(crate) inline_write: crate::inline_preparation::InlineWrite,
    pub(crate) reservation_wait: Option<crate::inline_preparation::InlineWait>,
    pub(crate) placement: Option<crate::placement::PlacementAdmission>,
    context: Option<DfsNamespaceOperationContext>,
    request: Option<DfsNamespaceRequestRecord>,
    durability: NamespaceDurability,
    planning: Arc<Mutex<NamespacePlanningState>>,
}

impl DfsNamespaceExecution {
    pub(crate) fn begin_planning(&self) -> NamespacePlanningGuard {
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.depth == 0 {
            state.reads = NamespaceReadSet::default();
            state.answers.clear();
        }
        state.depth += 1;
        NamespacePlanningGuard {
            state: Arc::clone(&self.planning),
            suspended: None,
        }
    }

    /// A separately planned publication (or a request served while waiting for
    /// another request) must collect its own inputs. Its caller's prepared
    /// records retain their original comparisons when this phase completes.
    pub(crate) fn begin_independent_planning(&self) -> NamespacePlanningGuard {
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // The claims the operation holds go with it: a run in this phase
        // takes the claim of the job it steps.
        let held_job_claims = std::mem::take(&mut state.held_job_claims);
        let suspended = std::mem::replace(
            &mut *state,
            NamespacePlanningState {
                depth: 1,
                reads: NamespaceReadSet::default(),
                held_job_claims,
                answers: BTreeMap::new(),
            },
        );
        NamespacePlanningGuard {
            state: Arc::clone(&self.planning),
            suspended: Some(suspended),
        }
    }

    /// Keep what an applied mutation of this operation left at the paths
    /// its caller is answered at.
    pub(crate) fn record_answers(
        &self,
        entries: impl IntoIterator<Item = crate::DfsNamespaceAnswerEntry>,
    ) {
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for entry in entries {
            state.answers.insert(entry.path.clone(), entry);
        }
    }

    /// What this operation's mutations left at the normalized `path`.
    pub(crate) fn answer(&self, path: &str) -> Option<crate::DfsNamespaceAnswerEntry> {
        self.planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .answers
            .get(path)
            .cloned()
    }

    /// The live entry this operation's mutations left for `object_id`,
    /// wherever it lies.
    pub(crate) fn answer_for_object(
        &self,
        object_id: &DfsObjectId,
    ) -> Option<crate::DfsNamespaceAnswerEntry> {
        self.planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .answers
            .values()
            .find(|answer| {
                &answer.entry.object_id == object_id
                    && answer.entry.kind != crate::DfsObjectKind::Tombstone
            })
            .cloned()
    }

    /// Hold `claim` until this operation ends or a run of its job takes it.
    pub(crate) fn hold_job_claim(&self, claim: crate::maintenance::job_claims::DfsJobStepClaim) {
        self.planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .held_job_claims
            .push(claim);
    }

    /// The claim on the job `job_id` this operation holds.
    pub(crate) fn take_held_job_claim(
        &self,
        job_id: &str,
    ) -> Option<crate::maintenance::job_claims::DfsJobStepClaim> {
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let held = state
            .held_job_claims
            .iter()
            .position(|claim| claim.job_id() == job_id)?;
        let mut claim = state.held_job_claims.swap_remove(held);
        claim.leave_phase();
        Some(claim)
    }

    /// Release the claims a completed phase handed to an operation that
    /// ended without a run of their jobs taking them. An operation in
    /// progress keeps its claims.
    pub(crate) fn release_idle_job_claims(&self) {
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let released = if state.depth == 0 {
            std::mem::take(&mut state.held_job_claims)
        } else {
            Vec::new()
        };
        drop(state);
        drop(released);
    }

    pub(crate) fn captured_reads(&self) -> Option<NamespaceReadSet> {
        let state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (state.depth > 0).then(|| state.reads.clone())
    }

    pub(crate) fn observe_object(
        &self,
        file_system_id: &DfsFileSystemId,
        object_id: &DfsObjectId,
        object: Option<&DfsObjectMetadata>,
    ) {
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.depth == 0 {
            return;
        }
        let version = object.map(|object| object.version.clone());
        let key = (file_system_id.clone(), object_id.clone());
        // Keep the original predicate even if a later lookup sees a successor.
        // Only predicates in a publication's footprint are bound and checked;
        // other phases of a multi-step operation may legitimately advance.
        state.reads.objects.entry(key).or_insert(version);
    }

    pub(crate) fn observe_path(
        &self,
        file_system_id: &DfsFileSystemId,
        path: &str,
        object: Option<&DfsObjectMetadata>,
    ) {
        if let Some(object) = object {
            self.observe_object(file_system_id, &object.object_id, Some(object));
        }
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.depth == 0 {
            return;
        }
        let key = (
            file_system_id.clone(),
            crate::namespace::metadata_path(path),
        );
        let occupant = object.map(|object| object.object_id.clone());
        state.reads.paths.entry(key).or_insert(occupant);
    }

    pub(crate) fn publication_completed(&self, objects: &[DfsObjectMetadata]) {
        let written = objects
            .iter()
            .map(|o| (o.file_system_id.clone(), o.object_id.clone()))
            .collect::<std::collections::BTreeSet<_>>();
        let paths = objects
            .iter()
            .map(|o| {
                (
                    o.file_system_id.clone(),
                    crate::namespace::metadata_path(&o.path),
                )
            })
            .collect::<std::collections::BTreeSet<_>>();
        let mut state = self
            .planning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.reads.objects.retain(|key, _| !written.contains(key));
        state.reads.paths.retain(|key, occupant| {
            !paths.contains(key)
                && !occupant
                    .as_ref()
                    .is_some_and(|id| written.contains(&(key.0.clone(), id.clone())))
        });
    }

    pub(crate) fn begin_request(&mut self, request: Option<DfsNamespaceRequestRecord>) {
        self.request = request;
        self.durability = NamespaceDurability::default();
    }

    /// The caller decides terminal versus pending from the returned evidence.
    /// Clearing the request can never leave stale durability flags behind.
    pub(crate) fn finish_request(&mut self) -> NamespaceDurability {
        self.request = None;
        std::mem::take(&mut self.durability)
    }

    pub(crate) fn prepare_inline_content(
        &mut self,
        store: &crate::LocalContentStore,
        object: &DfsObjectMetadata,
        target: &DfsVersion,
        bytes: &[u8],
        plan: impl FnOnce() -> crate::inline_preparation::InlineWritePlan,
    ) -> crate::content_store::Result<Option<crate::content_store::ContentManifest>> {
        let Some(request) = self.request.as_ref() else {
            return Ok(None);
        };
        self.inline_write
            .content(request, store, object, target, bytes, plan)
    }

    pub(crate) fn request(&self) -> Option<&DfsNamespaceRequestRecord> {
        self.request.as_ref()
    }

    pub(crate) fn take_request(&mut self) -> Option<DfsNamespaceRequestRecord> {
        self.request.take()
    }

    pub(crate) fn restore_request(&mut self, request: Option<DfsNamespaceRequestRecord>) {
        self.request = request;
    }

    pub(crate) fn record_prepare(&mut self) {
        self.durability.prepare_recorded = true;
    }
    pub(crate) fn record_job(&mut self) {
        self.durability.job_recorded = true;
    }

    /// Observe the actual original coordinator after a phase, even when no
    /// new journal write was needed. A terminal matching caller must not keep
    /// the Running fact left by an earlier cursor update in this invocation.
    pub(crate) fn observe_coordinator_job(&mut self, job: &crate::DfsNamespaceJobRecord) {
        if job.status == crate::DfsNamespaceJobStatus::Running {
            self.record_job();
        } else if self.request.as_ref().is_some_and(|request| {
            job.origin.as_ref().is_some_and(|origin| origin.matches_request(request))
        }) {
            self.durability.job_recorded = false;
        }
    }

    /// Intermediate cross-shard publications retain feed provenance without
    /// completing the outer request. Job evidence is deliberately retained.
    pub(crate) fn suspend_request_prepare(&mut self) -> (Option<DfsNamespaceRequestRecord>, bool) {
        (
            self.request.take(),
            std::mem::take(&mut self.durability.prepare_recorded),
        )
    }

    pub(crate) fn restore_request_prepare(
        &mut self,
        saved: (Option<DfsNamespaceRequestRecord>, bool),
    ) {
        self.request = saved.0;
        self.durability.prepare_recorded = saved.1;
    }

    pub(crate) fn context(&self) -> Option<&DfsNamespaceOperationContext> {
        self.context.as_ref()
    }
    pub(crate) fn context_mut(&mut self) -> Option<&mut DfsNamespaceOperationContext> {
        self.context.as_mut()
    }

    pub(crate) fn replace_context(
        &mut self,
        context: Option<DfsNamespaceOperationContext>,
    ) -> Option<DfsNamespaceOperationContext> {
        std::mem::replace(&mut self.context, context)
    }

    pub(crate) fn is_quiescent(&self) -> bool {
        self.context.is_none()
            && self.request.is_none()
            && self.durability == NamespaceDurability::default()
            && self
                .planning
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .depth
                == 0
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_capture_preserves_original_versions_and_distinguishes_missing_absence() {
        let fs = crate::sifs_file_system_id();
        let parent =
            crate::namespace::directory_object("/services", sinomo_core::node::NodeId::generate());
        let mut later = parent.clone();
        later.version = crate::namespace::next_version(&parent.version);
        let execution = DfsNamespaceExecution::default();
        let planning = execution.begin_planning();
        execution.observe_path(&fs, "/services", Some(&parent));
        execution.observe_path(&fs, "/services", Some(&later));
        let original = execution.captured_reads().unwrap();
        let mut objects = vec![crate::DfsNamespaceObjectVersionExpectation {
            object_id: parent.object_id.clone(),
            expected_version: Some(later.version.clone()),
        }];
        let mut paths = vec![crate::DfsNamespacePathOccupantExpectation {
            path: "/services".into(),
            expected_object_id: Some(parent.object_id.clone()),
        }];
        original
            .bind_recorded_expectations(&fs, &mut objects, &mut paths)
            .unwrap();
        assert_eq!(objects[0].expected_version, Some(parent.version.clone()));
        drop(planning);
        assert!(execution.captured_reads().is_none());
        assert!(
            NamespaceReadSet::default()
                .bind_recorded_expectations(&fs, &mut objects, &mut paths)
                .is_err()
        );
        let new_object = crate::DfsObjectId::generate();
        let mut absent_object = vec![crate::DfsNamespaceObjectVersionExpectation {
            object_id: new_object,
            expected_version: None,
        }];
        let mut absent_path = vec![crate::DfsNamespacePathOccupantExpectation {
            path: "/services/new".into(),
            expected_object_id: None,
        }];
        NamespaceReadSet::default()
            .bind_recorded_expectations(&fs, &mut absent_object, &mut absent_path)
            .unwrap();
        assert!(absent_object[0].expected_version.is_none());
        assert!(absent_path[0].expected_object_id.is_none());
        let mut recorded_absence = NamespaceReadSet::default();
        recorded_absence
            .objects
            .insert((fs.clone(), parent.object_id.clone()), None);
        recorded_absence
            .paths
            .insert((fs.clone(), "services".into()), None);
        recorded_absence
            .bind_recorded_expectations(&fs, &mut objects, &mut paths)
            .unwrap();
        assert!(objects[0].expected_version.is_none());
        assert!(paths[0].expected_object_id.is_none());
    }

    #[test]
    fn finishing_request_returns_evidence_and_clears_its_lifetime() {
        let mut execution = DfsNamespaceExecution::default();
        execution.begin_request(None);
        execution.record_prepare();
        execution.record_job();
        assert!(!execution.is_quiescent());
        assert_eq!(
            execution.finish_request(),
            NamespaceDurability {
                prepare_recorded: true,
                job_recorded: true
            }
        );
        assert!(execution.is_quiescent());
        execution.begin_request(None);
        assert_eq!(execution.finish_request(), NamespaceDurability::default());
    }

    #[test]
    fn intermediate_publication_preserves_outer_prepare_and_job_evidence() {
        let mut execution = DfsNamespaceExecution::default();
        execution.record_prepare();
        execution.record_job();
        let saved = execution.suspend_request_prepare();
        assert_eq!(
            execution.durability,
            NamespaceDurability {
                prepare_recorded: false,
                job_recorded: true
            }
        );
        execution.restore_request_prepare(saved);
        assert_eq!(
            execution.finish_request(),
            NamespaceDurability {
                prepare_recorded: true,
                job_recorded: true
            }
        );
    }
}

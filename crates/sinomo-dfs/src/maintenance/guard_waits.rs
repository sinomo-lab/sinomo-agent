//! Whom a primary refused as busy, by the guard that refused them, and the
//! notice each gets when that guard ends.
//!
//! A primary refuses another node's namespace job phase, or a job step's
//! read, as busy while one of its guards holds what the request would change
//! or read:
//!
//! - a Running cross-shard job row it holds, as primary or replica, whose
//!   paths no other work may change while the job moves them (its lock);
//! - a directory move's destination reservation row on its shard;
//! - the rows another move's source custody fences on its shard while that
//!   move's adoption waits on another node.
//!
//! The refused step waits on the node that sent it, and nothing there ends
//! the guard. So the primary records whom it refused, by guard, and when the
//! guard ends it sends each of them `dfs.namespace.job.guard_released`
//! naming the refused request (see `phase_resends.rs` for the sender's side).
//!
//! Each guard reports itself as it refuses, inside the refusal scope the
//! request's handler opens; a guard is named by an identity that is never
//! reused, the job id of a Running row (a row leaves Running once) or the
//! fence's own id. When the request is answered busy, the handler records the
//! refused request on each guard that reported, then checks that the guard is
//! still there under the same lock its end takes; a guard that already ended
//! is reported at once. Whoever takes a record sends its notice, so each is
//! sent once. A lock keeps its records with its registry entry and a fence
//! with its rows; a reservation's records are kept here and taken when the
//! reservation is released.
//!
//! A notice is sent once, through the node's object transport, and ends at
//! its answer or the network's verdict; a lost one leaves the refused step
//! to its re-send timer. The records live in memory: after a restart the
//! refused node's timer sends its request again, and this node decides it
//! anew.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use sinomo_core::node::NodeId;

use crate::{
    DfsJobGuard, DfsJobGuardKind, DfsJobGuardReleased, DfsMessageTransport, DfsMetadataShardId,
    DfsNamespaceCommand, DfsNamespaceOperation, NetworkedDfsService,
};

/// A guard that refused a request on this thread, as it reported itself.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum DfsRefusingGuard {
    /// The lock of the Running cross-shard job `job_id`.
    Lock {
        job_id: String,
        shard_id: Option<DfsMetadataShardId>,
        path: String,
    },
    /// The destination reservation row `job_id` on `shard_id`.
    Reservation {
        job_id: String,
        shard_id: DfsMetadataShardId,
        path: String,
    },
    /// The source family reservation row `job_id` on `shard_id`, which
    /// fences the family another move's adopt step moves.
    SourceReservation {
        job_id: String,
        shard_id: DfsMetadataShardId,
        path: String,
    },
    /// The source-row fence `fence`, which another move's custody holds.
    Fence {
        fence: u64,
        shard_id: DfsMetadataShardId,
        job_id: Option<String>,
        path: String,
    },
}

impl DfsRefusingGuard {
    fn wire(&self) -> DfsJobGuard {
        match self {
            Self::Lock {
                job_id,
                shard_id,
                path,
            } => DfsJobGuard {
                kind: DfsJobGuardKind::MoveLock,
                shard_id: shard_id.as_ref().map(|shard| shard.0.clone()),
                job_id: Some(job_id.clone()),
                path: path.clone(),
            },
            Self::Reservation {
                job_id,
                shard_id,
                path,
            } => DfsJobGuard {
                kind: DfsJobGuardKind::DestinationReservation,
                shard_id: Some(shard_id.0.clone()),
                job_id: Some(job_id.clone()),
                path: path.clone(),
            },
            Self::SourceReservation {
                job_id,
                shard_id,
                path,
            } => DfsJobGuard {
                kind: DfsJobGuardKind::SourceRowsFence,
                shard_id: Some(shard_id.0.clone()),
                job_id: Some(job_id.clone()),
                path: path.clone(),
            },
            Self::Fence {
                shard_id,
                job_id,
                path,
                ..
            } => DfsJobGuard {
                kind: DfsJobGuardKind::SourceRowsFence,
                shard_id: Some(shard_id.0.clone()),
                job_id: job_id.clone(),
                path: path.clone(),
            },
        }
    }
}

thread_local! {
    static REFUSALS: RefCell<Option<Vec<DfsRefusingGuard>>> = const { RefCell::new(None) };
}

/// The guards that refuse anything on this thread while it lives.
pub(crate) struct DfsGuardRefusalScope {
    previous: Option<Vec<DfsRefusingGuard>>,
}

impl DfsGuardRefusalScope {
    pub(crate) fn enter() -> Self {
        Self {
            previous: REFUSALS.with(|current| current.borrow_mut().replace(Vec::new())),
        }
    }

    /// The guards that refused something in this scope, each once.
    pub(crate) fn finish(mut self) -> Vec<DfsRefusingGuard> {
        let previous = self.previous.take();
        let mut refused = REFUSALS
            .with(|current| std::mem::replace(&mut *current.borrow_mut(), previous))
            .unwrap_or_default();
        refused.sort();
        refused.dedup();
        std::mem::forget(self);
        refused
    }
}

impl Drop for DfsGuardRefusalScope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        REFUSALS.with(|current| *current.borrow_mut() = previous);
    }
}

/// `guard` refuses what this thread is doing.
pub(crate) fn report_refusing_guard(guard: DfsRefusingGuard) {
    REFUSALS.with(|current| {
        if let Some(refused) = current.borrow_mut().as_mut() {
            refused.push(guard);
        }
    });
}

/// A request this node refused, to be reported when its guard ends.
#[derive(Clone, Debug)]
pub(crate) struct DfsRefusedRequest {
    /// This node's data root, whose object transport sends the notice.
    root: PathBuf,
    /// The node that sent the request.
    requester: NodeId,
    notice: DfsJobGuardReleased,
}

impl DfsRefusedRequest {
    /// Whom the notice goes to, and the request it names.
    pub(crate) fn key(&self) -> (NodeId, String) {
        (self.requester.clone(), self.notice.request_id.clone())
    }
}

/// The records of refused requests, by the request they name.
pub(crate) type DfsRefusedRequests = BTreeMap<(NodeId, String), DfsRefusedRequest>;

/// The refused requests of each destination reservation, by this node and
/// the reservation's job id.
static RESERVATIONS: Mutex<BTreeMap<(NodeId, String), DfsRefusedRequests>> =
    Mutex::new(BTreeMap::new());

/// Test support: how many notices each data root has sent, by guard kind.
#[cfg(test)]
static SENT: Mutex<BTreeMap<(PathBuf, DfsJobGuardKind), usize>> = Mutex::new(BTreeMap::new());

/// Test support: how many notices the node at `root` has sent for guards of
/// `kind`, or of every kind.
#[cfg(test)]
pub(crate) fn notices_sent(root: &std::path::Path, kind: Option<DfsJobGuardKind>) -> usize {
    SENT.lock()
        .unwrap_or_else(|error| error.into_inner())
        .iter()
        .filter(|((sent, sent_kind), _)| sent == root && kind.is_none_or(|kind| kind == *sent_kind))
        .map(|(_, count)| *count)
        .sum()
}

/// Test support: the guards that refused each request, by guard key, and the
/// guards that ended, whether or not a record of a refusal reached them.
#[cfg(test)]
static REFUSED_BY: Mutex<BTreeMap<String, Vec<String>>> = Mutex::new(BTreeMap::new());
#[cfg(test)]
static ENDED_GUARDS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// Test support: the guard `key` ended (`lock:<job>`,
/// `reservation:<node>:<job>` or `fence:<id>`).
#[cfg(test)]
pub(crate) fn note_guard_end_for_test(key: String) {
    ENDED_GUARDS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(key);
}

/// Test support: whether a guard that refused `request_id` has ended. A step
/// its timer sends again while this holds missed that guard's notice.
#[cfg(test)]
pub(crate) fn refusing_guard_ended_for_test(request_id: &str) -> bool {
    let refused = REFUSED_BY
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(request_id)
        .cloned()
        .unwrap_or_default();
    let ended = ENDED_GUARDS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    refused.iter().any(|key| ended.contains(key))
}

/// Send the notice of each of `refused`: its guard ended.
pub(crate) fn guard_ended(refused: impl IntoIterator<Item = DfsRefusedRequest>) {
    for request in refused {
        #[cfg(test)]
        {
            *SENT
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .entry((request.root.clone(), request.notice.guard.kind))
                .or_default() += 1;
        }
        match crate::source_adoption::actor_for_root(&request.root) {
            Ok(actor) => actor.send_job_guard_released(&request.requester, request.notice),
            Err(error) => tracing::debug!(target: "sinomo.dfs", %error,
                requester = %request.requester, request = %request.notice.request_id,
                "a released guard's notice has no transport to go through"),
        }
    }
}

/// The reservation `job_id` on `node` was released: report it to the
/// requests it refused.
pub(crate) fn reservation_ended(node: &NodeId, job_id: &str) {
    #[cfg(test)]
    note_guard_end_for_test(format!("reservation:{node}:{job_id}"));
    let refused = RESERVATIONS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .remove(&(node.clone(), job_id.to_owned()));
    if let Some(refused) = refused {
        guard_ended(refused.into_values());
    }
}

/// The node at `root` stopped: the requests it refused are no longer its to
/// report. Their senders' timers send them again.
pub(crate) fn release_for_stopped_node(root: &std::path::Path) {
    let mut reservations = RESERVATIONS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    for refused in reservations.values_mut() {
        refused.retain(|_, request| request.root != root);
    }
    reservations.retain(|_, refused| !refused.is_empty());
}

/// The job id a phase names, where it names one.
fn phase_job_id(operation: &DfsNamespaceOperation) -> Option<String> {
    match operation {
        DfsNamespaceOperation::AdoptObjectAtPath {
            source: Some(source),
            ..
        } => Some(source.binding.job_id.clone()),
        DfsNamespaceOperation::AdoptObjectAtPath {
            source_offer: Some(source_offer),
            ..
        } => Some(source_offer.job_id.clone()),
        DfsNamespaceOperation::ParentCountParticipant {
            coordinator_job, ..
        } => Some(coordinator_job.job_id.clone()),
        DfsNamespaceOperation::ReleaseDirectoryMoveDestination { reservation } => reservation
            .directory_move_destination_reservation()
            .map(|reservation| reservation.coordinator_job_id.to_owned()),
        DfsNamespaceOperation::InstallHardlinkTargetFence { fence, .. } => {
            Some(fence.job_id.clone())
        }
        DfsNamespaceOperation::CommitHardlinkTargetFence { fence_job_id, .. } => {
            Some(fence_job_id.clone())
        }
        _ => None,
    }
}

/// Whether a request refused as busy waits on the node that sent it for the
/// guard's end: a namespace job's phase, or a read a job step makes, a path
/// lookup or a metadata query such as a stat of an alias's target.
pub(crate) fn refusal_is_awaited(operation: &DfsNamespaceOperation) -> bool {
    crate::service_routed_namespace::namespace_operation_is_job_phase(operation)
        || matches!(
            operation,
            DfsNamespaceOperation::LookupPath { .. }
                | DfsNamespaceOperation::LookupPaths { .. }
                | DfsNamespaceOperation::MetadataQuery { .. }
        )
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    /// `source` reports that the guard that refused one of this node's job
    /// requests ended: the step waiting on that refusal becomes due.
    pub(crate) fn hear_job_guard_released(
        &mut self,
        source: &NodeId,
        notice: &DfsJobGuardReleased,
    ) {
        let Some(root) = self
            .publication_execution
            .current()
            .map(|owners| owners.data_root().to_path_buf())
        else {
            return;
        };
        if let Some(owner) = crate::maintenance::phase_resends::hear_guard_released(
            &root,
            source,
            &notice.request_id,
        ) {
            crate::maintenance::phase_resends::wake_owner(&root, &owner);
        }
    }

    /// `command`, from `requester`, was answered busy because of `guards`:
    /// record it on each, so each guard's end reports it. A guard that has
    /// already ended reports it now.
    pub(crate) fn record_busy_refusal(
        &mut self,
        requester: &NodeId,
        command: &DfsNamespaceCommand,
        guards: Vec<DfsRefusingGuard>,
    ) {
        // Only a node with an object transport sends notices; a plain
        // service's refused requests are sent again by their timers.
        let Some(root) = self
            .publication_execution
            .current()
            .map(|owners| owners.data_root().to_path_buf())
        else {
            return;
        };
        for guard in guards {
            #[cfg(test)]
            REFUSED_BY
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .entry(command.request_id.clone())
                .or_default()
                .push(match &guard {
                    DfsRefusingGuard::Lock { job_id, .. } => format!("lock:{job_id}"),
                    DfsRefusingGuard::Reservation { job_id, .. }
                    | DfsRefusingGuard::SourceReservation { job_id, .. } => {
                        format!("reservation:{}:{job_id}", self.node_id)
                    }
                    DfsRefusingGuard::Fence { fence, .. } => format!("fence:{fence}"),
                });
            let request = DfsRefusedRequest {
                root: root.clone(),
                requester: requester.clone(),
                notice: DfsJobGuardReleased {
                    file_system_id: command.file_system_id.clone(),
                    request_id: command.request_id.clone(),
                    job_id: phase_job_id(&command.operation),
                    coordinator_shard: command.coordinator_shard.clone(),
                    guard: guard.wire(),
                    guard_shard: None,
                },
            };
            match &guard {
                DfsRefusingGuard::Lock { job_id, .. } => {
                    if let Err(request) = self
                        .cross_shard_namespace_locks
                        .record_refused(job_id, request)
                    {
                        guard_ended([request]);
                    }
                }
                DfsRefusingGuard::Fence { fence, .. } => {
                    if let Err(request) =
                        crate::publication_guard::record_refused_by_fence(*fence, request)
                    {
                        guard_ended([request]);
                    }
                }
                DfsRefusingGuard::SourceReservation {
                    job_id, shard_id, ..
                } => {
                    RESERVATIONS
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .entry((self.node_id.clone(), job_id.clone()))
                        .or_default()
                        .insert(request.key(), request);
                    // The release may have come between the refusal and this
                    // record: the reservation's row decides. A read that
                    // fails keeps the record; the release reports it.
                    let ended = self.metadata_backend.as_ref().is_some_and(|backend| {
                        backend
                            .source_family_reservation_fences(shard_id, job_id)
                            .is_ok_and(|fences| !fences)
                    });
                    if ended {
                        reservation_ended(&self.node_id, job_id);
                    }
                }
                DfsRefusingGuard::Reservation {
                    job_id,
                    shard_id,
                    path,
                } => {
                    RESERVATIONS
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .entry((self.node_id.clone(), job_id.clone()))
                        .or_default()
                        .insert(request.key(), request);
                    // The release may have come between the refusal and
                    // this record: the rows the guard read decide, read the
                    // same way. A read that fails keeps the record; the
                    // release reports it.
                    let ended = self.metadata_backend.as_ref().is_some_and(|backend| {
                        backend
                            .directory_move_destination_reservations(
                                shard_id,
                                &command.file_system_id,
                                path,
                            )
                            .is_ok_and(|covering| {
                                !covering.iter().any(|row| {
                                    &row.job_id == job_id
                                        && row.status == crate::DfsNamespaceJobStatus::Running
                                })
                            })
                    });
                    if ended {
                        reservation_ended(&self.node_id, job_id);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(
        root: &std::path::Path,
        request_id: &str,
        kind: DfsJobGuardKind,
    ) -> DfsRefusedRequest {
        DfsRefusedRequest {
            root: root.to_path_buf(),
            requester: NodeId::from_legacy_named("guard-waits-requester").unwrap(),
            notice: DfsJobGuardReleased {
                file_system_id: crate::sifs_file_system_id(),
                request_id: request_id.into(),
                job_id: None,
                coordinator_shard: None,
                guard: DfsJobGuard {
                    kind,
                    shard_id: None,
                    job_id: Some("guard".into()),
                    path: "/guarded".into(),
                },
                guard_shard: None,
            },
        }
    }

    #[test]
    fn a_lock_reports_each_request_it_refused_once_when_it_ends() {
        let root = PathBuf::from("/nonexistent/guard-waits-lock");
        let kind = Some(DfsJobGuardKind::MoveLock);
        let locks = crate::service_state::DfsCrossShardNamespaceLockRegistry::default();
        locks.upsert_job(
            None,
            "moving".into(),
            crate::sifs_file_system_id(),
            "/moving".to_string(),
        );
        let lock = |id| refused(&root, id, DfsJobGuardKind::MoveLock);
        assert!(locks.record_refused("moving", lock("phase")).is_ok());
        assert!(
            locks.record_refused("moving", lock("phase")).is_ok(),
            "a repeat is one record"
        );
        assert!(
            locks.record_refused("ended", lock("other")).is_err(),
            "a lock no longer held hands the request back to be reported now"
        );
        // A rebuild that keeps the job keeps its records and reports nothing.
        locks.replace_jobs([(
            None,
            "moving".to_string(),
            crate::sifs_file_system_id(),
            "/moving".to_string(),
        )]);
        assert_eq!(notices_sent(&root, kind), 0);
        locks.observe_job(
            None,
            &crate::DfsNamespaceJobRecord {
                status: crate::DfsNamespaceJobStatus::Completed,
                ..test_job("moving")
            },
        );
        assert_eq!(
            notices_sent(&root, kind),
            1,
            "the lock's end reports its one record"
        );
        locks.remove_job("moving");
        assert_eq!(notices_sent(&root, kind), 1, "and only once");
        // A rebuild that drops a job ends its lock.
        locks.upsert_job(
            None,
            "dropped".into(),
            crate::sifs_file_system_id(),
            "/dropped".to_string(),
        );
        assert!(
            locks
                .record_refused("dropped", lock("dropped-phase"))
                .is_ok()
        );
        locks.replace_jobs(std::iter::empty::<(
            Option<DfsMetadataShardId>,
            String,
            crate::DfsFileSystemId,
            String,
        )>());
        assert_eq!(notices_sent(&root, kind), 2);
    }

    fn test_job(job_id: &str) -> crate::DfsNamespaceJobRecord {
        let now = time::OffsetDateTime::now_utc();
        crate::DfsNamespaceJobRecord {
            job_id: job_id.into(),
            file_system_id: crate::sifs_file_system_id(),
            kind: crate::DfsNamespaceJobKind::RenameObjectAcrossShardPrimaries,
            root_path: "/moving".into(),
            target_path: Some("/moved".into()),
            origin: None,
            status: crate::DfsNamespaceJobStatus::Running,
            pending_frames: Vec::new(),
            processed_object_count: 0,
            created_at: now,
            updated_at: now,
            completed_at: None,
            failure_reason: None,
            answer_entries: Vec::new(),
        }
    }

    #[test]
    fn a_fence_reports_the_requests_it_refused_when_it_drops() {
        let dir = std::env::temp_dir().join(format!("guard-waits-fence-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let root = dir.join("root");
        let kind = Some(DfsJobGuardKind::SourceRowsFence);
        let scope = crate::publication_guard::DfsPublicationOwnerScope::for_backend(
            &dir,
            crate::sifs_file_system_id(),
            DfsMetadataShardId::new("users"),
        )
        .unwrap();
        let fence = crate::publication_guard::DfsSourceFamilyFence::job_row(&scope, "moving");
        let id = fence.fence_id();
        assert!(
            crate::publication_guard::record_refused_by_fence(
                id,
                refused(&root, "phase", DfsJobGuardKind::SourceRowsFence)
            )
            .is_ok()
        );
        assert_eq!(notices_sent(&root, kind), 0);
        drop(fence);
        assert_eq!(notices_sent(&root, kind), 1);
        assert!(
            crate::publication_guard::record_refused_by_fence(
                id,
                refused(&root, "late", DfsJobGuardKind::SourceRowsFence)
            )
            .is_err(),
            "a dropped fence hands a late record back"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_reservation_reports_on_its_release_and_a_stopped_node_forgets_its_records() {
        let root = PathBuf::from("/nonexistent/guard-waits-reservation");
        let kind = Some(DfsJobGuardKind::DestinationReservation);
        let node = NodeId::from_legacy_named("guard-waits-reservation").unwrap();
        let record = |job: &str, id: &str| {
            let request = refused(&root, id, DfsJobGuardKind::DestinationReservation);
            RESERVATIONS
                .lock()
                .unwrap()
                .entry((node.clone(), job.into()))
                .or_default()
                .insert(request.key(), request);
        };
        record("reserved", "phase");
        reservation_ended(&node, "other");
        assert_eq!(notices_sent(&root, kind), 0);
        reservation_ended(&node, "reserved");
        reservation_ended(&node, "reserved");
        assert_eq!(notices_sent(&root, kind), 1);
        record("kept", "phase");
        release_for_stopped_node(&root);
        reservation_ended(&node, "kept");
        assert_eq!(
            notices_sent(&root, kind),
            1,
            "a stopped node's records are gone"
        );
    }

    #[test]
    fn a_refusal_scope_collects_each_reporting_guard_once_and_restores_the_outer_scope() {
        let guard = |path: &str| DfsRefusingGuard::Lock {
            job_id: "job".into(),
            shard_id: None,
            path: path.into(),
        };
        report_refusing_guard(guard("/outside"));
        let outer = DfsGuardRefusalScope::enter();
        report_refusing_guard(guard("/outer"));
        let inner = DfsGuardRefusalScope::enter();
        report_refusing_guard(guard("/inner"));
        report_refusing_guard(guard("/inner"));
        assert_eq!(inner.finish(), vec![guard("/inner")]);
        report_refusing_guard(guard("/outer-again"));
        assert_eq!(outer.finish(), vec![guard("/outer"), guard("/outer-again")]);
        let dropped = DfsGuardRefusalScope::enter();
        report_refusing_guard(guard("/dropped"));
        drop(dropped);
        assert!(REFUSALS.with(|current| current.borrow().is_none()));
    }
}

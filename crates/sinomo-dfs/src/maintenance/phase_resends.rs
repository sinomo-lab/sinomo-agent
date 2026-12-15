//! What runs a namespace job step again after another node refused its
//! request as busy, or answered its phase deciding nothing.
//!
//! A job step sends phases, and reads, to the primaries of other shards. A
//! primary refuses one as busy while one of its guards holds the paths or
//! rows the request would change: a Running cross-shard job's lock, a
//! directory move's destination reservation, or another move's source-row
//! fence. Nothing on the step's own node ends that guard, so the primary
//! that refused the request reports the guard's end to the node that sent it
//! (`dfs.namespace.job.guard_released`, see `guard_waits.rs`).
//!
//! The step's node records each request a step hands off before it is sent,
//! by its request id and the node it goes to, whether the jobs pass runs the
//! step or the pending request that started its job does. A refusal of that
//! request parks the step, which then waits for one of two events:
//!
//! - the notice from that node naming that request: the step is due at
//!   once. A notice that arrives while the request's answer is still on its
//!   way marks the request released, and the park that answer brings makes
//!   the step due at once;
//! - the step's re-send timer, a fallback with the park's backoff and no cap
//!   on attempts. It covers a notice that is lost, a primary that restarted
//!   and lost its records, and one that predates the notice.
//!
//! A phase whose answer decided nothing (its outcome is unknown) parks its
//! step on the same timer, and on the events that can end that uncertainty
//! (see `park_undecided`). A notice for any other request, from any other
//! node, or for a step no longer parked changes nothing. A jobs pass leaves a
//! parked step to these events, and pending-request recovery leaves the
//! request that started its job to them, unless an answer or a phase's
//! result came for that request. A step's park ends whenever the step runs
//! again; the timer's backoff doubles with each park that a timer ended and
//! restarts once a notice ends one or an answer decides the request.
//!
//! The records live in memory. After a restart the startup maintenance pass
//! runs every Running job again, and its steps send their requests anew.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sinomo_core::local::SinomoDataDir;
use sinomo_core::node::NodeId;

use crate::read_handoff::DfsReadOwner;

type Wake = Arc<dyn Fn() + Send + Sync>;

/// A step's request handed off to another node.
struct Sent {
    owner: DfsReadOwner,
    /// What ran the step when it handed the request off: the job, or the
    /// request it runs under.
    driver: DfsReadOwner,
    target: NodeId,
    /// The target reported the guard that refused this request ended before
    /// the refusal parked the step.
    released: bool,
}

/// A step that waits to run again.
struct Parked {
    /// The refused request and the node that refused it; `None` for a phase
    /// whose answer decided nothing.
    request: Option<(String, NodeId)>,
    due: Instant,
    /// The request whose job the step belongs to, when it has one: request
    /// recovery leaves it to the step's events too.
    origin: Option<DfsReadOwner>,
    /// For a phase whose answer decided nothing: the records it was sent
    /// under (see `park_undecided`), each followed through the node's
    /// publications. A publication that moves the shard of one (see
    /// `records_moved`) makes the step due.
    records: Vec<crate::service_record_follow::DfsFollowedShardRecord>,
    /// For a phase whose answer decided nothing: the watch of its receiver's
    /// path, whose return makes the step due.
    _path_back: Option<PathBackWatch>,
}

type PathBackWatch = (
    Arc<dyn Fn() + Send + Sync>,
    Option<crate::runtime_host::DfsPeerPathBackWatch>,
);

#[derive(Default)]
struct RootSteps {
    sent: BTreeMap<String, Sent>,
    parked: BTreeMap<DfsReadOwner, Parked>,
    /// Each owner's parks in a row that its timer ended.
    attempts: BTreeMap<DfsReadOwner, u32>,
    /// The maintenance loop's edge that takes its timer again.
    wake: Option<Wake>,
    #[cfg(test)]
    first_backoff: Option<Duration>,
}

impl RootSteps {
    fn is_empty(&self) -> bool {
        self.sent.is_empty()
            && self.parked.is_empty()
            && self.attempts.is_empty()
            && self.wake.is_none()
            && self.test_settings_empty()
    }

    #[cfg(test)]
    fn test_settings_empty(&self) -> bool {
        self.first_backoff.is_none()
    }

    #[cfg(not(test))]
    fn test_settings_empty(&self) -> bool {
        true
    }

    fn backoff(&self, attempt: u32) -> Duration {
        #[cfg(test)]
        if let Some(first) = self.first_backoff {
            return first.saturating_mul(
                u32::try_from(crate::transfer::repair_retry_delay_ticks(attempt))
                    .unwrap_or(u32::MAX),
            );
        }
        Duration::from_nanos(crate::transfer::repair_retry_delay_nanos_for_ticks(
            crate::transfer::repair_retry_delay_ticks(attempt),
        ))
    }
}

static ROOTS: Mutex<BTreeMap<PathBuf, RootSteps>> = Mutex::new(BTreeMap::new());

/// Test support: each node's refused steps its timer sent again, as (the
/// guard that refused the step had ended: a missed notice, it still held).
#[cfg(test)]
static TIMER_RESENDS: Mutex<BTreeMap<PathBuf, (usize, usize)>> = Mutex::new(BTreeMap::new());

/// Test support: the node at `root`'s refused steps its timer sent again,
/// as (missed notices, re-sends while the refusing guard held).
#[cfg(test)]
pub(crate) fn timer_resends_for_test(root: &Path) -> (usize, usize) {
    TIMER_RESENDS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(root)
        .copied()
        .unwrap_or_default()
}

fn with_root<R>(root: &Path, f: impl FnOnce(&mut RootSteps) -> R) -> R {
    let mut roots = ROOTS.lock().unwrap_or_else(|error| error.into_inner());
    let steps = roots.entry(root.to_path_buf()).or_default();
    let result = f(steps);
    if steps.is_empty() {
        roots.remove(root);
    }
    result
}

fn wake_timer(root: &Path) {
    if let Some(wake) = with_root(root, |steps| steps.wake.clone()) {
        wake();
    }
}

/// `owner`'s step on the node at `root`, run by `driver`, hands off
/// `request_id`, to be sent to `target`. A driver runs a step with one
/// request out at a time: this record replaces that driver's earlier one for
/// the step, whose send ended without an answer the step took, such as a
/// read parked until its path or its shard comes back. A read leaves the job
/// to any driver, so the job and the request it runs under may each have one
/// out.
pub(crate) fn sent(
    root: &Path,
    request_id: &str,
    owner: DfsReadOwner,
    driver: DfsReadOwner,
    target: &NodeId,
) {
    with_root(root, |steps| {
        steps
            .sent
            .retain(|_, sent| sent.owner != owner || sent.driver != driver);
        steps.sent.insert(
            request_id.to_owned(),
            Sent {
                owner,
                driver,
                target: target.clone(),
                released: false,
            },
        );
    });
}

/// The step that handed off `request_id`, while its record lasts.
fn sender(root: &Path, request_id: &str) -> Option<DfsReadOwner> {
    with_root(root, |steps| {
        steps.sent.get(request_id).map(|sent| sent.owner.clone())
    })
}

/// The answer to `request_id` decided something other than a busy refusal:
/// its record ends, and its owner's backoff restarts.
pub(crate) fn answered(root: &Path, request_id: &str) {
    with_root(root, |steps| {
        if let Some(sent) = steps.sent.remove(request_id) {
            steps.attempts.remove(&sent.owner);
        }
    });
}

fn park(
    steps: &mut RootSteps,
    owner: DfsReadOwner,
    request: Option<(String, NodeId)>,
    origin: Option<DfsReadOwner>,
) -> &mut Parked {
    let attempt = steps
        .attempts
        .get(&owner)
        .copied()
        .unwrap_or(0)
        .saturating_add(1);
    steps.attempts.insert(owner.clone(), attempt);
    let due = Instant::now()
        .checked_add(steps.backoff(attempt))
        .unwrap_or_else(Instant::now);
    steps.parked.insert(
        owner.clone(),
        Parked {
            request,
            due,
            origin,
            records: Vec::new(),
            _path_back: None,
        },
    );
    steps.parked.get_mut(&owner).expect("parked above")
}

/// The answer to `request_id` refused `owner`'s step as busy. Park the step
/// until the refusing node's notice or the step's re-send timer. Returns
/// true when that notice already came: the step is due now and nothing is
/// parked; the caller makes it due.
pub(crate) fn park_refused(
    root: &Path,
    owner: DfsReadOwner,
    request_id: &str,
    origin: Option<DfsReadOwner>,
) -> bool {
    let released = with_root(root, |steps| {
        let sent = steps.sent.remove(request_id);
        if sent.as_ref().is_some_and(|sent| sent.released) {
            steps.attempts.remove(&owner);
            return true;
        }
        let request = sent.map(|sent| (request_id.to_owned(), sent.target));
        park(steps, owner, request, origin);
        false
    });
    if !released {
        wake_timer(root);
    }
    released
}

/// `owner`'s phase was answered deciding nothing, or its delivery failed:
/// park the step. Failure is paced: the step runs again on its re-send
/// timer, or on an event that can end the uncertainty, the return of the
/// receiver's path or a publication that moves a shard whose record the
/// phase was sent under (`target`): an owned target phase's coordinator
/// shard or receiver, the shard whose primary a source adoption call
/// calls.
pub(crate) fn park_undecided(
    root: &Path,
    owner: DfsReadOwner,
    origin: Option<DfsReadOwner>,
    target: Option<(NodeId, Vec<crate::DfsMetadataShardConfig>)>,
) {
    let (receiver, records) = match target {
        Some((receiver, records)) => (Some(receiver), records),
        None => (None, Vec::new()),
    };
    let mut records: Vec<_> = records
        .into_iter()
        .map(crate::service_record_follow::DfsFollowedShardRecord::new)
        .collect();
    // A record that moved before this park is the event already.
    let moved = crate::maintenance::job_triggers::latest_publication(root)
        .is_some_and(|snapshot| records_moved(&snapshot, &mut records));
    let path_back = receiver.map(|receiver| {
        let on_path_back: Arc<dyn Fn() + Send + Sync> = Arc::new({
            let root = root.to_path_buf();
            let owner = owner.clone();
            move || make_due(&root, &owner)
        });
        let watch = crate::runtime_host::watch_peer_path_back(
            &SinomoDataDir::new(root.to_path_buf()),
            receiver,
            Arc::downgrade(&on_path_back),
        );
        (on_path_back, watch)
    });
    with_root(root, |steps| {
        let parked = park(steps, owner, None, origin);
        parked.records = records;
        parked._path_back = path_back;
        if moved {
            parked.due = Instant::now();
        }
    });
    wake_timer(root);
}

/// An event ended `owner`'s wait: its step is due now.
fn make_due(root: &Path, owner: &DfsReadOwner) {
    let parked = with_root(root, |steps| {
        steps
            .parked
            .get_mut(owner)
            .map(|parked| parked.due = Instant::now())
            .is_some()
    });
    if parked {
        wake_timer(root);
    }
}

/// Whether `snapshot` moved the shard of one of `records`
/// ([`crate::service_record_follow::DfsFollowedShardRecord`]): it holds the
/// shard at a higher epoch, or no longer holds it after a publication caught
/// up with the record. A publication that lags a record, keeps its epoch,
/// or cannot be read has not moved the shard. Each record notes whether
/// `snapshot` caught up with it.
fn records_moved(
    snapshot: &crate::DfsConfigurationSnapshot,
    records: &mut [crate::service_record_follow::DfsFollowedShardRecord],
) -> bool {
    let mut moved = false;
    for followed in records {
        moved |= snapshot
            .metadata_shards(&followed.record().file_system_id)
            .ok()
            .flatten()
            .is_some_and(|shards| followed.moved_in(&shards));
    }
    moved
}

/// The node at `root` published `snapshot`: a step parked on an undecided
/// phase is due once a shard whose record it was sent under moved.
pub(crate) fn records_published(root: &Path, snapshot: &crate::DfsConfigurationSnapshot) {
    let now = Instant::now();
    let moved = with_root(root, |steps| {
        let mut moved = false;
        for parked in steps.parked.values_mut() {
            if !parked.records.is_empty() && records_moved(snapshot, &mut parked.records) {
                parked.due = now;
                moved = true;
            }
        }
        moved
    });
    if moved {
        wake_timer(root);
    }
}

/// Whether the job step of the request `owner` is parked here: request
/// recovery leaves the request to the step's events.
pub(crate) fn request_parked(root: &Path, owner: &DfsReadOwner) -> bool {
    with_root(root, |steps| {
        steps
            .parked
            .values()
            .any(|parked| parked.origin.as_ref() == Some(owner))
    })
}

/// Whether `owner`'s step on the node at `root` is parked: a pass leaves it
/// to the events above, which make it due.
pub(crate) fn parked(root: &Path, owner: &DfsReadOwner) -> bool {
    with_root(root, |steps| steps.parked.contains_key(owner))
}

/// `owner` runs again: whatever it was parked on, its park ends.
pub(crate) fn running(root: &Path, owner: &DfsReadOwner) {
    with_root(root, |steps| {
        steps.parked.remove(owner);
    });
}

/// The job `job_id` left Running on the node at `root`: forget its records.
pub(crate) fn job_ended(root: &Path, job_id: &str) {
    let owner = DfsReadOwner::Job(job_id.to_owned());
    with_root(root, |steps| {
        steps.sent.retain(|_, sent| sent.owner != owner);
        steps.parked.remove(&owner);
        steps.attempts.remove(&owner);
    });
}

/// `source` reported that the guard that refused `request_id` ended. The
/// step that waits on that refusal is due: returns its owner. A request
/// still on its way is marked released instead. Anything else is dropped.
pub(crate) fn hear_guard_released(
    root: &Path,
    source: &NodeId,
    request_id: &str,
) -> Option<DfsReadOwner> {
    with_root(root, |steps| {
        if let Some(sent) = steps.sent.get_mut(request_id) {
            if &sent.target == source {
                sent.released = true;
            }
            return None;
        }
        let owner = steps
            .parked
            .iter()
            .find(|(_, parked)| {
                parked
                    .request
                    .as_ref()
                    .is_some_and(|(request, target)| request == request_id && target == source)
            })
            .map(|(owner, _)| owner.clone())?;
        steps.parked.remove(&owner);
        steps.attempts.remove(&owner);
        Some(owner)
    })
}

/// Make `owner` on the node at `root` due and wake that node's maintenance,
/// which runs it first.
pub(crate) fn wake_owner(root: &Path, owner: &DfsReadOwner) {
    crate::read_handoff::resume(root, owner);
    crate::runtime_host::notify_daemon_dfs_maintenance_work(&SinomoDataDir::new(
        root.to_path_buf(),
    ));
}

/// When the first parked step of the node at `root` is due.
pub(crate) fn next_due(root: &Path) -> Option<Instant> {
    with_root(root, |steps| {
        steps.parked.values().map(|parked| parked.due).min()
    })
}

/// Take the parked steps of the node at `root` whose timer is due at `now`.
/// Their owners keep their backoff.
pub(crate) fn take_due(root: &Path, now: Instant) -> Vec<DfsReadOwner> {
    with_root(root, |steps| {
        let due = steps
            .parked
            .iter()
            .filter(|(_, parked)| parked.due <= now)
            .map(|(owner, _)| owner.clone())
            .collect::<Vec<_>>();
        for owner in &due {
            let _parked = steps.parked.remove(owner);
            #[cfg(test)]
            if let Some((request, _)) = _parked.and_then(|parked| parked.request) {
                let missed =
                    crate::maintenance::guard_waits::refusing_guard_ended_for_test(&request);
                let mut counts = TIMER_RESENDS
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                let counts = counts.entry(root.to_path_buf()).or_default();
                if missed {
                    counts.0 += 1;
                } else {
                    counts.1 += 1;
                }
            }
        }
        due
    })
}

/// The maintenance loop's edge for the node at `root`: called when a park
/// may have moved the loop's next timer earlier.
pub(crate) fn register_timer_wake(
    root: &Path,
    wake: impl Fn() + Send + Sync + 'static,
) -> DfsPhaseResendWakeRegistration {
    let wake: Wake = Arc::new(wake);
    with_root(root, |steps| steps.wake = Some(Arc::clone(&wake)));
    DfsPhaseResendWakeRegistration {
        root: root.to_path_buf(),
        wake,
    }
}

/// Unregisters its timer wake when dropped, and drops the node's records:
/// its maintenance has stopped, and its jobs send their requests again when
/// it next runs.
pub(crate) struct DfsPhaseResendWakeRegistration {
    root: PathBuf,
    wake: Wake,
}

impl Drop for DfsPhaseResendWakeRegistration {
    fn drop(&mut self) {
        let mut roots = ROOTS.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(steps) = roots.get_mut(&self.root)
            && steps
                .wake
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &self.wake))
        {
            roots.remove(&self.root);
        }
    }
}

impl<T: crate::DfsMessageTransport> crate::NetworkedDfsService<T> {
    /// This run took the answer to its job request `request_id`. A busy
    /// refusal is kept for the run's park, which waits for the refusing
    /// node's notice; any other answer ends the request's record.
    pub(crate) fn note_remote_job_answer(&mut self, request_id: &str, busy: bool) {
        let Some(root) = self
            .publication_execution
            .current()
            .map(|owners| owners.data_root().to_path_buf())
        else {
            return;
        };
        if busy {
            self.remote_busy_refusal = Some(request_id.to_owned());
        } else {
            answered(&root, request_id);
        }
    }

    /// Park `owner`'s step on the node at `root`, which another node refused
    /// as busy, or wake it now when that node already reported the guard's
    /// end. Returns false when this run took no such refusal: the step was
    /// refused by a guard of this node.
    pub(crate) fn park_remote_busy_refusal(
        &mut self,
        root: &Path,
        job: &crate::DfsNamespaceJobRecord,
    ) -> bool {
        let Some(request_id) = self.remote_busy_refusal.take() else {
            return false;
        };
        let owner = DfsReadOwner::Job(job.job_id.clone());
        let origin = job
            .origin
            .as_ref()
            .map(|origin| DfsReadOwner::request(&origin.requester_node_id, &origin.request_id));
        if park_refused(root, owner.clone(), &request_id, origin) {
            wake_owner(root, &owner);
        }
        true
    }

    /// [`Self::park_remote_busy_refusal`] for the run of the pending request
    /// `request`, whose job's step another node refused as busy: the step is
    /// the one that handed off the refused request, by its record. Returns
    /// false when this run took no such refusal, or when the record ended,
    /// such as when a newer send of the same step replaced it: that send's
    /// answer parks the step.
    pub(crate) fn park_request_busy_refusal(
        &mut self,
        root: &Path,
        request: &DfsReadOwner,
    ) -> bool {
        let Some(owner) = self
            .remote_busy_refusal
            .as_deref()
            .and_then(|request_id| sender(root, request_id))
        else {
            return false;
        };
        let request_id = self
            .remote_busy_refusal
            .take()
            .expect("the refusal was read above");
        if park_refused(root, owner.clone(), &request_id, Some(request.clone())) {
            wake_owner(root, &owner);
        }
        true
    }
}

/// Whether `result`, a remote answer, refused its request as busy.
pub(crate) fn answer_is_busy(result: &crate::DfsNamespaceResult) -> bool {
    matches!(
        result,
        crate::DfsNamespaceResult::Rejected {
            posix_error: Some(crate::DfsNamespacePosixError::Busy { .. }),
            ..
        }
    )
}

/// Test support: the owners parked on the node at `root`, with whether each
/// waits on a refusal (true) or on an undecided phase (false).
#[cfg(test)]
pub(crate) fn parked_owners(root: &Path) -> BTreeMap<DfsReadOwner, bool> {
    ROOTS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(root)
        .map(|steps| {
            steps
                .parked
                .iter()
                .map(|(owner, parked)| (owner.clone(), parked.request.is_some()))
                .collect()
        })
        .unwrap_or_default()
}

/// Test support: the first backoff of the node at `root`'s parks, doubling
/// as [`crate::transfer::repair_retry_delay_ticks`] does.
#[cfg(test)]
pub(crate) fn set_first_backoff_for_test(root: &Path, first: Duration) {
    with_root(root, |steps| steps.first_backoff = Some(first));
}

/// Test support: make every parked step of the node at `root` due now and
/// wake its loop.
#[cfg(test)]
pub(crate) fn elapse_backoffs_for_test(root: &Path) {
    let now = Instant::now();
    with_root(root, |steps| {
        for parked in steps.parked.values_mut() {
            parked.due = now;
        }
    });
    wake_timer(root);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str) -> NodeId {
        NodeId::from_legacy_named(name).unwrap()
    }

    fn job(id: &str) -> DfsReadOwner {
        DfsReadOwner::Job(id.into())
    }

    #[test]
    fn a_notice_wakes_only_the_step_parked_on_its_request_from_its_node() {
        let root = PathBuf::from("/nonexistent/phase-resends-notice");
        let (target, other) = (node("phase-resends-target"), node("phase-resends-other"));
        sent(&root, "phase-1", job("refused"), job("refused"), &target);
        assert!(!park_refused(&root, job("refused"), "phase-1", None));
        assert_eq!(
            parked_owners(&root),
            BTreeMap::from([(job("refused"), true)])
        );
        assert_eq!(
            hear_guard_released(&root, &other, "phase-1"),
            None,
            "another node"
        );
        assert_eq!(
            hear_guard_released(&root, &target, "phase-2"),
            None,
            "another request"
        );
        assert_eq!(
            hear_guard_released(&root, &target, "phase-1"),
            Some(job("refused"))
        );
        assert!(parked_owners(&root).is_empty());
        assert_eq!(
            hear_guard_released(&root, &target, "phase-1"),
            None,
            "a duplicate notice wakes nothing"
        );
        assert!(ROOTS.lock().unwrap().get(&root).is_none(), "nothing kept");
    }

    #[test]
    fn a_notice_before_the_park_makes_the_step_due_at_its_park() {
        let root = PathBuf::from("/nonexistent/phase-resends-early");
        let target = node("phase-resends-early-target");
        sent(&root, "phase", job("early"), job("early"), &target);
        assert_eq!(hear_guard_released(&root, &target, "phase"), None);
        assert!(
            park_refused(&root, job("early"), "phase", None),
            "due at once"
        );
        assert!(parked_owners(&root).is_empty());
        assert!(ROOTS.lock().unwrap().get(&root).is_none());
    }

    #[test]
    fn a_decided_answer_or_a_new_run_ends_what_a_late_notice_could_wake() {
        let root = PathBuf::from("/nonexistent/phase-resends-late");
        let target = node("phase-resends-late-target");
        sent(&root, "phase", job("late"), job("late"), &target);
        answered(&root, "phase");
        assert_eq!(hear_guard_released(&root, &target, "phase"), None);
        sent(&root, "phase", job("late"), job("late"), &target);
        assert!(!park_refused(&root, job("late"), "phase", None));
        running(&root, &job("late"));
        assert_eq!(
            hear_guard_released(&root, &target, "phase"),
            None,
            "a step that runs again is no longer parked"
        );
        job_ended(&root, "late");
        assert!(ROOTS.lock().unwrap().get(&root).is_none());
    }

    #[test]
    fn a_newer_send_replaces_the_owners_unanswered_record() {
        let root = PathBuf::from("/nonexistent/phase-resends-superseded");
        let target = node("phase-resends-superseded-target");
        sent(&root, "read-1", job("reading"), job("reading"), &target);
        sent(&root, "other", job("other"), job("other"), &target);
        sent(&root, "read-2", job("reading"), job("reading"), &target);
        assert_eq!(
            hear_guard_released(&root, &target, "read-1"),
            None,
            "the earlier send's record ended"
        );
        answered(&root, "read-2");
        answered(&root, "other");
        assert!(ROOTS.lock().unwrap().get(&root).is_none(), "nothing kept");
    }

    #[test]
    fn a_step_run_by_its_job_and_by_its_request_keeps_a_record_of_each_read() {
        let root = PathBuf::from("/nonexistent/phase-resends-two-drivers");
        let target = node("phase-resends-two-drivers-target");
        let request = DfsReadOwner::request(&target, "origin");
        sent(&root, "by-request", job("step"), request.clone(), &target);
        sent(&root, "by-job", job("step"), job("step"), &target);
        assert_eq!(
            sender(&root, "by-request"),
            Some(job("step")),
            "the job's own read does not end the request's record"
        );
        assert!(!park_refused(
            &root,
            job("step"),
            "by-request",
            Some(request.clone())
        ));
        assert!(request_parked(&root, &request));
        assert_eq!(
            hear_guard_released(&root, &target, "by-request"),
            Some(job("step")),
            "the notice naming the request's read wakes the step"
        );
        answered(&root, "by-job");
        job_ended(&root, "step");
        assert!(ROOTS.lock().unwrap().get(&root).is_none(), "nothing kept");
    }

    #[test]
    fn the_re_send_timer_doubles_to_its_interval_bound_without_an_attempt_cap() {
        let root = PathBuf::from("/nonexistent/phase-resends-backoff");
        let owner = job("backing-off");
        let mut intervals = Vec::new();
        for _ in 0..12 {
            let before = Instant::now();
            park_undecided(&root, owner.clone(), None, None);
            let due = next_due(&root).expect("every park arms its timer");
            intervals.push(due.duration_since(before).as_secs());
            let fired = take_due(&root, due);
            assert_eq!(fired, vec![owner.clone()]);
        }
        assert_eq!(
            intervals,
            [5, 10, 20, 40, 80, 160, 320, 320, 320, 320, 320, 320]
        );
        assert_eq!(
            take_due(&root, Instant::now() + Duration::from_secs(3600)),
            Vec::<DfsReadOwner>::new(),
            "a timer of a step no longer parked fires nothing"
        );
        sent(
            &root,
            "phase",
            owner.clone(),
            owner.clone(),
            &node("phase-resends-backoff-target"),
        );
        answered(&root, "phase");
        park_undecided(&root, owner.clone(), None, None);
        let due = next_due(&root).unwrap();
        assert!(
            due.duration_since(Instant::now()) <= Duration::from_secs(5),
            "a decided answer restarts the backoff"
        );
        job_ended(&root, "backing-off");
        assert!(ROOTS.lock().unwrap().get(&root).is_none());
    }
}

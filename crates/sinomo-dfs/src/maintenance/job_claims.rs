//! One driver steps a namespace job at a time, and a refused step's wake.
//!
//! A node's job has several drivers: the served request that started it
//! steps it inline, a request maintenance recovers runs it again, and the
//! jobs pass resumes it. Each takes the job's step claim on the node around
//! its steps and releases it when it stops driving the job: on success, on
//! an error and on cancellation. A step that hands a phase to its host hands
//! the claim with it: the phase holds the claim while it is out, its
//! completion gives the claim to the run that takes the phase's result, and
//! a phase that fails, is dropped, or ends with its node releases the claim.
//! So no other driver steps the job, and no second phase of the same frame
//! goes out, while a phase of the job is with a host. A read maintenance
//! hands off is not such a phase: it changes nothing, its owner runs again
//! with the answer, and meanwhile any driver may step the job. A driver that finds
//! the job claimed does not step it and is not refused as busy. It waits for
//! the claim's release, an event, holding no lanes or admission, and then
//! reads the job again: a job that ended answers it, and one that still runs
//! is stepped if it still needs to be.
//!
//! A driver other than the jobs pass that releases its claim while the job
//! still runs makes the job due: the release requests a jobs turn for the
//! job's shard, so the job runs on that release alone. A job whose step
//! parked on an event, such as a shard's storage activation, is not due: the
//! event wakes it. A job whose step a shard's pending membership handoff
//! refused is due once that handoff ends (see `job_triggers.rs`). The jobs
//! pass's own release requests nothing: that pass decides what its Running
//! jobs wait for. The exception is a phase that maintenance handed to its
//! host and whose result no run of the job took, because its turn yielded or
//! ended first: the pass's decision went with it, so that phase's release
//! makes the job due. A failed phase, and a read maintenance hands off, keep
//! their own rules.
//!
//! - A served request hands the wait to its host and runs again once the
//!   claim is released.
//! - Maintenance leaves the job, or the request it recovers, for now and
//!   records the wait here; the release marks that owner due and wakes the
//!   node's maintenance.
//! - A caller without a host waits in place; it holds no admission.
//!
//! A job step that another move's guard or a fence on a row it writes refuses
//! as busy stays Running. A guard of this node: its owner waits here until a
//! job on the node ends or a fence that refused a publication is dropped;
//! either marks it due and wakes the node's maintenance. A guard of another
//! node: the step waits in `phase_resends.rs` for that node's notice of the
//! guard's end, or for its re-send timer.
//!
//! A request that meets another request's running job at its own paths is a
//! conflicting operation and waits here for a job on the node to end, then
//! runs again: a served request hands the wait to its host, which ends it at
//! that end or at its requester's budget or departure; a request maintenance
//! recovers stays pending and the end marks it due; a caller without a host
//! waits in place. The node's count of ended jobs, read before the request
//! reads the job, keeps an end in between from being missed. A served
//! request's wait also ends when the node's projection shows the shard that
//! holds that job at another primary or epoch: a takeover moves the job
//! elsewhere, so no end of it comes to this node, and the request then ends
//! as one that met a lost primary does.
//!
//! A served namespace request has a driver of its own: the served call. While
//! a call serves the request, across every phase it hands to its host,
//! maintenance does not recover the request. It records its wait here, and
//! the end of the last call serving the request marks it due and wakes the
//! node's maintenance.
//!
//! The records live in memory. After a restart no step holds a claim and no
//! call serves a request, and the startup maintenance pass runs every Running
//! job again.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Condvar, Mutex};
use std::time::Instant;

use sinomo_core::local::SinomoDataDir;
use sinomo_core::node::NodeId;

use crate::DfsMetadataShardId;
use crate::read_handoff::DfsReadOwner;

/// A maintenance owner to run again, with its node's data root.
type Waiter = (PathBuf, DfsReadOwner);

/// The claimed jobs, by node and job id, with the maintenance owners that
/// wait for each claim's release.
static CLAIMS: Mutex<BTreeMap<(NodeId, String), BTreeSet<Waiter>>> = Mutex::new(BTreeMap::new());
static RELEASED: Condvar = Condvar::new();

/// The requests served calls drive, by node, requester and request id: how
/// many calls serve each, and the maintenance owners that wait for the last
/// one to end.
type ServedRequest = (NodeId, NodeId, String);
static SERVED: Mutex<BTreeMap<ServedRequest, (usize, BTreeSet<Waiter>)>> =
    Mutex::new(BTreeMap::new());

/// One served call's drive of a namespace request. Dropping the last one
/// lets maintenance recover the request.
#[derive(Debug)]
pub(crate) struct DfsServedRequestDrive(ServedRequest);

impl Drop for DfsServedRequestDrive {
    fn drop(&mut self) {
        let mut served = SERVED.lock().unwrap_or_else(|error| error.into_inner());
        let Some((calls, _)) = served.get_mut(&self.0) else {
            return;
        };
        *calls = calls.saturating_sub(1);
        if *calls > 0 {
            return;
        }
        let waiters = served.remove(&self.0).map(|(_, waiters)| waiters);
        drop(served);
        wake(waiters.unwrap_or_default());
    }
}

/// A served call on `node` drives the request `request_id` of
/// `requester_node_id` until the returned drive is dropped.
pub(crate) fn drive_served_request(
    node: &NodeId,
    requester_node_id: &NodeId,
    request_id: &str,
) -> DfsServedRequestDrive {
    let key = (
        node.clone(),
        requester_node_id.clone(),
        request_id.to_owned(),
    );
    SERVED
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .entry(key.clone())
        .or_default()
        .0 += 1;
    DfsServedRequestDrive(key)
}

/// Whether a served call on `node` drives the request. If one does and
/// `waiter` is given, that owner runs again when the last call ends.
pub(crate) fn served_request_driven(
    node: &NodeId,
    requester_node_id: &NodeId,
    request_id: &str,
    waiter: Option<Waiter>,
) -> bool {
    let key = (
        node.clone(),
        requester_node_id.clone(),
        request_id.to_owned(),
    );
    let mut served = SERVED.lock().unwrap_or_else(|error| error.into_inner());
    let Some((_, waiters)) = served.get_mut(&key) else {
        return false;
    };
    waiters.extend(waiter);
    true
}

/// The owners whose job step a guard or fence refused as busy, or whose
/// request waits for another request's job to end, by node.
static BUSY: Mutex<BTreeMap<NodeId, BTreeSet<Waiter>>> = Mutex::new(BTreeMap::new());

/// How many jobs have ended on each node. Taken after `BUSY` when both are.
static ENDED: Mutex<BTreeMap<NodeId, u64>> = Mutex::new(BTreeMap::new());
static JOB_ENDED: Condvar = Condvar::new();

/// The wakers of waits that a job's end on a node ends but that block on
/// something else, a configuration watch, by node and registration.
type EndWaker = std::sync::Arc<dyn Fn() + Send + Sync>;
static END_WAKERS: Mutex<BTreeMap<NodeId, BTreeMap<u64, EndWaker>>> = Mutex::new(BTreeMap::new());
static NEXT_END_WAKER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Keeps one job-end waker registered on a node until dropped.
struct EndWakerRegistration(NodeId, u64);

impl Drop for EndWakerRegistration {
    fn drop(&mut self) {
        let mut wakers = END_WAKERS.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(node) = wakers.get_mut(&self.0) {
            node.remove(&self.1);
            if node.is_empty() {
                wakers.remove(&self.0);
            }
        }
    }
}

fn register_end_waker(node: &NodeId, waker: EndWaker) -> EndWakerRegistration {
    let id = NEXT_END_WAKER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    END_WAKERS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .entry(node.clone())
        .or_default()
        .insert(id, waker);
    EndWakerRegistration(node.clone(), id)
}

/// One driver's claim on a job's step. Dropping it releases the claim.
#[derive(Debug)]
pub(crate) struct DfsJobStepClaim {
    node: NodeId,
    job_id: String,
    /// The node's data root and the job's shard, whose jobs turn the
    /// release requests while the job still runs.
    due: Option<(PathBuf, DfsMetadataShardId)>,
    /// The same, for a maintenance driver's claim: the release requests that
    /// turn only while a phase it handed off holds the claim unconsumed.
    unconsumed_phase: Option<(PathBuf, DfsMetadataShardId)>,
    /// Whether `due` came from `unconsumed_phase`.
    phase_due: bool,
}

impl DfsJobStepClaim {
    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    /// Release this claim with a jobs turn over `shard` on the node at
    /// `root` requested, unless the job ends first.
    pub(crate) fn due_on_release(mut self, root: PathBuf, shard: DfsMetadataShardId) -> Self {
        self.due = Some((root, shard));
        self
    }

    /// Release this maintenance driver's claim with a jobs turn over `shard`
    /// on the node at `root` requested only while a phase it handed off
    /// holds it unconsumed: a phase whose result no run of the job took.
    pub(crate) fn due_if_phase_unconsumed(
        mut self,
        root: PathBuf,
        shard: DfsMetadataShardId,
    ) -> Self {
        self.unconsumed_phase = Some((root, shard));
        self
    }

    /// A phase the job's step handed off holds this claim from now on.
    pub(crate) fn enter_phase(&mut self) {
        if self.due.is_none()
            && let Some(due) = self.unconsumed_phase.take()
        {
            self.due = Some(due);
            self.phase_due = true;
        }
    }

    /// A run of the job took the phase's result, or the phase's own rule
    /// decides what its job waits for.
    pub(crate) fn leave_phase(&mut self) {
        if std::mem::take(&mut self.phase_due) {
            self.unconsumed_phase = self.due.take();
        }
    }

    /// The claimed job ended: the release requests no jobs turn.
    pub(crate) fn job_ended(&mut self) {
        self.due = None;
    }

    /// The claimed job's step parked on an event that wakes the job: the
    /// release requests no jobs turn.
    pub(crate) fn job_waits_for_event(&mut self) {
        self.due = None;
    }

    /// The jobs turn the release would request, taken by a caller that
    /// requests it on a later event instead.
    pub(crate) fn take_due(&mut self) -> Option<(PathBuf, DfsMetadataShardId)> {
        self.due.take()
    }
}

impl Drop for DfsJobStepClaim {
    fn drop(&mut self) {
        let waiters = CLAIMS
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&(self.node.clone(), std::mem::take(&mut self.job_id)))
            .unwrap_or_default();
        RELEASED.notify_all();
        wake(waiters);
        if let Some((root, shard)) = self.due.take() {
            crate::maintenance::job_triggers::request_jobs_turn_while_running(&root, [shard]);
        }
    }
}

/// Claim the step of the job `job_id` on `node`; `None` while another driver
/// holds it.
pub(crate) fn try_claim(node: &NodeId, job_id: &str) -> Option<DfsJobStepClaim> {
    let mut claims = CLAIMS.lock().unwrap_or_else(|error| error.into_inner());
    let key = (node.clone(), job_id.to_owned());
    if claims.contains_key(&key) {
        return None;
    }
    claims.insert(key, BTreeSet::new());
    Some(DfsJobStepClaim {
        node: node.clone(),
        job_id: job_id.to_owned(),
        due: None,
        unconsumed_phase: None,
        phase_due: false,
    })
}

/// Run `owner` again once the claim on the job `job_id` on `node` is
/// released. Returns false when the job is not claimed any more: the caller
/// tries its claim again.
pub(crate) fn rerun_on_release(
    node: &NodeId,
    job_id: &str,
    root: PathBuf,
    owner: DfsReadOwner,
) -> bool {
    let mut claims = CLAIMS.lock().unwrap_or_else(|error| error.into_inner());
    let Some(waiters) = claims.get_mut(&(node.clone(), job_id.to_owned())) else {
        return false;
    };
    waiters.insert((root, owner));
    true
}

/// Wait until the job `job_id` on `node` is not claimed, or `deadline`
/// passes. Returns whether it was released.
pub(crate) fn wait_for_release(node: &NodeId, job_id: &str, deadline: Option<Instant>) -> bool {
    let key = (node.clone(), job_id.to_owned());
    let mut claims = CLAIMS.lock().unwrap_or_else(|error| error.into_inner());
    while claims.contains_key(&key) {
        match deadline {
            Some(deadline) => {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    return false;
                };
                claims = RELEASED
                    .wait_timeout(claims, remaining)
                    .unwrap_or_else(|error| error.into_inner())
                    .0;
            }
            None => {
                claims = RELEASED
                    .wait(claims)
                    .unwrap_or_else(|error| error.into_inner());
            }
        }
    }
    true
}

/// `owner`'s job step on `node` was refused as busy by another move's guard
/// or a fence of this node: it runs again when a job on the node ends or such
/// a fence is dropped.
pub(crate) fn rerun_on_busy_release(node: &NodeId, root: PathBuf, owner: DfsReadOwner) {
    BUSY.lock()
        .unwrap_or_else(|error| error.into_inner())
        .entry(node.clone())
        .or_default()
        .insert((root, owner));
}

/// A job on `node` ended: the steps it refused as busy, and the requests
/// that wait for a job on the node to end, run again.
pub(crate) fn note_busy_wait_event(node: &NodeId) {
    let mut busy = BUSY.lock().unwrap_or_else(|error| error.into_inner());
    {
        let mut ended = ENDED.lock().unwrap_or_else(|error| error.into_inner());
        let count = ended.entry(node.clone()).or_default();
        *count = count.wrapping_add(1);
        JOB_ENDED.notify_all();
    }
    let waiters = busy.remove(node).unwrap_or_default();
    drop(busy);
    let end_wakers = END_WAKERS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(node)
        .map(|wakers| wakers.values().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    for waker in end_wakers {
        waker();
    }
    wake(waiters);
}

/// How many jobs have ended on `node` so far. Read before reading a job
/// whose end a wait then waits for.
pub(crate) fn jobs_ended(node: &NodeId) -> u64 {
    ENDED
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(node)
        .copied()
        .unwrap_or_default()
}

/// The request `owner` that maintenance recovers waits for a job on `node`
/// to end: it runs again at the next end. Returns false when a job has ended
/// since the count `seen` was read: the caller reads its job again.
pub(crate) fn rerun_on_job_end(
    node: &NodeId,
    seen: u64,
    root: PathBuf,
    owner: DfsReadOwner,
) -> bool {
    let mut busy = BUSY.lock().unwrap_or_else(|error| error.into_inner());
    if jobs_ended(node) != seen {
        return false;
    }
    busy.entry(node.clone()).or_default().insert((root, owner));
    true
}

/// Wait as [`wait_for_job_end`] does, and also until `record_moved` holds
/// of `watch`, the node's configuration projection, checked on each of its
/// changes. Returns whether a job ended or the record moved. Neither a job's
/// end nor the departure is missed: each wakes the watch, whose wake is kept
/// until its next wait.
pub(crate) fn wait_for_job_end_or_record_move(
    node: &NodeId,
    seen: u64,
    deadline: Option<Instant>,
    cancellation: Option<&crate::DfsCancellationFlag>,
    watch: &mut dyn crate::DfsConfigurationChangeWatch,
    record_moved: impl Fn(&dyn crate::DfsConfigurationChangeWatch) -> bool,
) -> bool {
    let waker = watch.waker();
    let _end = register_end_waker(node, std::sync::Arc::clone(&waker));
    let _registration = cancellation.map(|cancellation| cancellation.register_waker(&waker));
    loop {
        if jobs_ended(node) != seen || record_moved(&*watch) {
            return true;
        }
        if cancellation.is_some_and(crate::DfsCancellationFlag::is_cancelled) {
            return false;
        }
        let wait = match deadline {
            Some(deadline) => match deadline.checked_duration_since(Instant::now()) {
                Some(remaining) => remaining,
                None => return false,
            },
            // No timer: only a change, a job's end or the departure wakes it.
            None => std::time::Duration::MAX,
        };
        if watch.wait_for_change(wait).is_err() {
            // The projection closed with its node.
            return false;
        }
    }
}

/// Wait until a job on `node` ends after the count `seen` was read, until
/// `deadline` passes, or until `cancellation` fires. Returns whether a job
/// ended.
pub(crate) fn wait_for_job_end(
    node: &NodeId,
    seen: u64,
    deadline: Option<Instant>,
    cancellation: Option<&crate::DfsCancellationFlag>,
) -> bool {
    let waker: crate::service_state::DfsCancellationWaker = std::sync::Arc::new(|| {
        let _ended = ENDED.lock().unwrap_or_else(|error| error.into_inner());
        JOB_ENDED.notify_all();
    });
    let _registration = cancellation.map(|cancellation| cancellation.register_waker(&waker));
    let mut ended = ENDED.lock().unwrap_or_else(|error| error.into_inner());
    loop {
        if ended.get(node).copied().unwrap_or_default() != seen {
            return true;
        }
        if cancellation.is_some_and(crate::DfsCancellationFlag::is_cancelled) {
            return false;
        }
        ended = match deadline {
            Some(deadline) => {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    return false;
                };
                JOB_ENDED
                    .wait_timeout(ended, remaining)
                    .unwrap_or_else(|error| error.into_inner())
                    .0
            }
            None => JOB_ENDED
                .wait(ended)
                .unwrap_or_else(|error| error.into_inner()),
        };
    }
}

/// A fence that refused a publication was dropped. Fences are the process's,
/// so every node's steps refused as busy run again.
pub(crate) fn note_refusing_fence_dropped() {
    let waiters = std::mem::take(&mut *BUSY.lock().unwrap_or_else(|error| error.into_inner()));
    wake(waiters.into_values().flatten().collect());
}

fn wake(waiters: BTreeSet<Waiter>) {
    let mut roots = BTreeSet::new();
    for (root, owner) in waiters {
        crate::read_handoff::resume(&root, &owner);
        roots.insert(root);
    }
    for root in roots {
        crate::runtime_host::notify_daemon_dfs_maintenance_work(&SinomoDataDir::new(root));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_served_request_is_its_calls_until_the_last_call_ends() {
        let node = NodeId::from_legacy_named("served-request-drive-node").unwrap();
        let requester = NodeId::from_legacy_named("served-request-drive-requester").unwrap();
        let root = PathBuf::from("/served-request-drive-root");
        let owner = DfsReadOwner::request(&requester, "request-1");
        assert!(!served_request_driven(&node, &requester, "request-1", None));
        let first = drive_served_request(&node, &requester, "request-1");
        let second = drive_served_request(&node, &requester, "request-1");
        assert!(served_request_driven(
            &node,
            &requester,
            "request-1",
            Some((root.clone(), owner.clone()))
        ));
        drop(first);
        assert!(
            served_request_driven(&node, &requester, "request-1", None),
            "another call still drives it"
        );
        assert!(!crate::read_handoff::due_owners(&root).contains(&owner));
        drop(second);
        assert!(!served_request_driven(&node, &requester, "request-1", None));
        assert!(
            crate::read_handoff::due_owners(&root).contains(&owner),
            "the last call's end marks the waiting recovery due"
        );
        crate::read_handoff::forget(&root, &owner);
    }

    #[test]
    fn one_driver_holds_a_step_and_its_release_wakes_the_waiters() {
        let node = NodeId::from_legacy_named("job-claims-node").unwrap();
        let claim = try_claim(&node, "job").expect("an unclaimed job is claimed");
        assert!(try_claim(&node, "job").is_none(), "one driver at a time");
        assert!(
            try_claim(&node, "other").is_some(),
            "another job is its own"
        );
        let soon = Some(Instant::now() + Duration::from_millis(50));
        assert!(!wait_for_release(&node, "job", soon));
        let waiter = std::thread::spawn({
            let node = node.clone();
            move || wait_for_release(&node, "job", None)
        });
        drop(claim);
        assert!(waiter.join().unwrap());
        assert!(!rerun_on_release(
            &node,
            "job",
            PathBuf::from("/nonexistent"),
            DfsReadOwner::Job("job".into())
        ));
        assert!(
            try_claim(&node, "job").is_some(),
            "a released claim is free"
        );
    }

    #[test]
    fn a_maintenance_claim_is_due_only_from_a_phase_no_run_took() {
        let node = NodeId::from_legacy_named("job-claims-phase-due").unwrap();
        let root = PathBuf::from("/nonexistent/job-claims-phase-due");
        let shard = DfsMetadataShardId::new("users");
        let _running = crate::maintenance::job_triggers::register_jobs_turn_wake(&root, || {});
        let claim = || {
            try_claim(&node, "phase")
                .unwrap()
                .due_if_phase_unconsumed(root.clone(), shard.clone())
        };
        drop(claim());
        assert!(
            !crate::maintenance::job_triggers::jobs_turn_requested(&root),
            "the pass's own release asks for nothing"
        );
        let mut taken = claim();
        taken.enter_phase();
        taken.leave_phase();
        drop(taken);
        assert!(
            !crate::maintenance::job_triggers::jobs_turn_requested(&root),
            "a phase whose result a run took asks for nothing"
        );
        let mut dropped = claim();
        dropped.enter_phase();
        drop(dropped);
        let turn = crate::maintenance::job_triggers::take_requested_jobs_turn(&root);
        assert_eq!(
            turn.shards(),
            &BTreeSet::from([shard]),
            "a phase no run took makes its job due"
        );
        turn.complete();
    }

    #[test]
    fn a_release_while_the_job_runs_requests_its_jobs_turn() {
        let node = NodeId::from_legacy_named("job-claims-due").unwrap();
        let root = PathBuf::from("/nonexistent/job-claims-due");
        let shard = DfsMetadataShardId::new("users");
        // A node that is not running asks for no turn.
        drop(
            try_claim(&node, "due")
                .unwrap()
                .due_on_release(root.clone(), shard.clone()),
        );
        assert!(
            !crate::maintenance::job_triggers::jobs_turn_requested(&root),
            "a release on a node whose maintenance does not run asks for nothing"
        );
        let _running = crate::maintenance::job_triggers::register_jobs_turn_wake(&root, || {});
        let claim = try_claim(&node, "due")
            .unwrap()
            .due_on_release(root.clone(), shard.clone());
        assert!(!crate::maintenance::job_triggers::jobs_turn_requested(
            &root
        ));
        drop(claim);
        let turn = crate::maintenance::job_triggers::take_requested_jobs_turn(&root);
        assert_eq!(turn.shards(), &BTreeSet::from([shard.clone()]));
        turn.complete();
        let mut ended = try_claim(&node, "due")
            .unwrap()
            .due_on_release(root.clone(), shard);
        ended.job_ended();
        drop(ended);
        assert!(
            !crate::maintenance::job_triggers::jobs_turn_requested(&root),
            "a job that ended asks for no turn"
        );
        drop(try_claim(&node, "due").unwrap());
        assert!(
            !crate::maintenance::job_triggers::jobs_turn_requested(&root),
            "the jobs pass's own release asks for no turn"
        );
    }

    #[test]
    fn a_maintenance_waiter_is_due_on_the_release() {
        let node = NodeId::from_legacy_named("job-claims-waiter").unwrap();
        let root = PathBuf::from("/nonexistent/job-claims-waiter");
        let owner = DfsReadOwner::Job("held".into());
        let claim = try_claim(&node, "held").unwrap();
        assert!(rerun_on_release(&node, "held", root.clone(), owner.clone()));
        assert!(!crate::read_handoff::due_owners(&root).contains(&owner));
        drop(claim);
        assert!(crate::read_handoff::due_owners(&root).contains(&owner));
        crate::read_handoff::forget(&root, &owner);
    }

    #[test]
    fn a_request_waiting_for_a_job_end_runs_on_an_end_after_its_count() {
        let node = NodeId::from_legacy_named("job-claims-job-end").unwrap();
        let other = NodeId::from_legacy_named("job-claims-job-end-other").unwrap();
        let root = PathBuf::from("/nonexistent/job-claims-job-end");
        let owner = DfsReadOwner::request(&other, "waiting-request");
        let seen = jobs_ended(&node);
        note_busy_wait_event(&node);
        assert!(
            !rerun_on_job_end(&node, seen, root.clone(), owner.clone()),
            "an end since the count was read is not waited for"
        );
        assert!(wait_for_job_end(&node, seen, None, None));
        let seen = jobs_ended(&node);
        assert!(rerun_on_job_end(&node, seen, root.clone(), owner.clone()));
        // Another node's end leaves the wait; a refusing fence's drop, which
        // other tests make, wakes every node's waiters, so the due owner is
        // not checked here.
        note_busy_wait_event(&other);
        let soon = Some(Instant::now() + Duration::from_millis(50));
        assert!(
            !wait_for_job_end(&node, seen, soon, None),
            "another node's end, then the deadline"
        );
        let departed = crate::DfsCancellationFlag::new();
        let waiter = std::thread::spawn({
            let node = node.clone();
            let departed = departed.clone();
            move || wait_for_job_end(&node, seen, None, Some(&departed))
        });
        departed.cancel();
        assert!(!waiter.join().unwrap(), "the departure ends the wait");
        let waiter = std::thread::spawn({
            let node = node.clone();
            move || wait_for_job_end(&node, seen, None, None)
        });
        note_busy_wait_event(&node);
        assert!(waiter.join().unwrap(), "an end on the node ends the wait");
        assert!(crate::read_handoff::due_owners(&root).contains(&owner));
        crate::read_handoff::forget(&root, &owner);
    }

    /// A configuration watch whose changes the test publishes.
    #[derive(Clone, Default)]
    struct PublishedChanges(std::sync::Arc<(Mutex<(u64, u64, bool, bool)>, Condvar)>);

    impl PublishedChanges {
        /// Publish a change; `moved` says the watched record moved in it.
        fn publish(&self, moved: bool) {
            let mut state = self.0.0.lock().unwrap();
            state.0 += 1;
            state.3 |= moved;
            self.0.1.notify_all();
        }
    }

    impl crate::DfsConfigurationChangeWatch for PublishedChanges {
        fn wait_for_change(&mut self, wait: Duration) -> Result<bool, sinomo_core::kv::KvError> {
            let end = Instant::now().checked_add(wait);
            let mut state = self.0.0.lock().unwrap();
            while state.0 == state.1 && !state.2 {
                state = match end {
                    Some(end) => match end.checked_duration_since(Instant::now()) {
                        Some(remaining) => self.0.1.wait_timeout(state, remaining).unwrap().0,
                        None => return Ok(false),
                    },
                    None => self.0.1.wait(state).unwrap(),
                };
            }
            let changed = state.0 != state.1;
            state.1 = state.0;
            state.2 = false;
            Ok(changed)
        }

        fn waker(&self) -> std::sync::Arc<dyn Fn() + Send + Sync> {
            let shared = std::sync::Arc::clone(&self.0);
            std::sync::Arc::new(move || {
                shared.0.lock().unwrap().2 = true;
                shared.1.notify_all();
            })
        }
    }

    #[test]
    fn a_wait_on_a_record_ends_at_a_job_end_a_record_move_or_the_departure() {
        let node = NodeId::from_legacy_named("job-claims-record-move").unwrap();
        let moved = |changes: &PublishedChanges| changes.0.0.lock().unwrap().3;
        let wait = |changes: PublishedChanges, departed: Option<crate::DfsCancellationFlag>| {
            let node = node.clone();
            std::thread::spawn(move || {
                let mut watch = changes.clone();
                let seen = jobs_ended(&node);
                wait_for_job_end_or_record_move(
                    &node,
                    seen,
                    None,
                    departed.as_ref(),
                    &mut watch,
                    |_| moved(&changes),
                )
            })
        };
        let changes = PublishedChanges::default();
        let waiter = wait(changes.clone(), None);
        changes.publish(false);
        changes.publish(true);
        assert!(waiter.join().unwrap(), "the record's move ends the wait");

        let changes = PublishedChanges::default();
        let departed = crate::DfsCancellationFlag::new();
        let waiter = wait(changes.clone(), Some(departed.clone()));
        departed.cancel();
        assert!(!waiter.join().unwrap(), "the departure ends the wait");

        let changes = PublishedChanges::default();
        let seen = jobs_ended(&node);
        let waiter = {
            let node = node.clone();
            let mut watch = changes.clone();
            std::thread::spawn(move || {
                wait_for_job_end_or_record_move(&node, seen, None, None, &mut watch, |_| false)
            })
        };
        note_busy_wait_event(&node);
        assert!(
            waiter.join().unwrap(),
            "a job's end on the node ends the wait"
        );
        let soon = Some(Instant::now() + Duration::from_millis(50));
        let mut watch = PublishedChanges::default();
        let seen = jobs_ended(&node);
        assert!(
            !wait_for_job_end_or_record_move(&node, seen, soon, None, &mut watch, |_| false),
            "the deadline ends the wait"
        );
    }

    #[test]
    fn a_step_refused_as_busy_is_due_on_a_job_end_or_a_refusing_fence_drop() {
        let node = NodeId::from_legacy_named("job-claims-busy").unwrap();
        let other = NodeId::from_legacy_named("job-claims-busy-other").unwrap();
        let root = PathBuf::from("/nonexistent/job-claims-busy");
        let owner = DfsReadOwner::Job("refused".into());
        rerun_on_busy_release(&node, root.clone(), owner.clone());
        note_busy_wait_event(&other);
        assert!(
            !crate::read_handoff::due_owners(&root).contains(&owner),
            "another node's job end"
        );
        note_busy_wait_event(&node);
        assert!(crate::read_handoff::due_owners(&root).contains(&owner));
        crate::read_handoff::forget(&root, &owner);
        rerun_on_busy_release(&node, root.clone(), owner.clone());
        note_refusing_fence_dropped();
        assert!(crate::read_handoff::due_owners(&root).contains(&owner));
        crate::read_handoff::forget(&root, &owner);
    }
}

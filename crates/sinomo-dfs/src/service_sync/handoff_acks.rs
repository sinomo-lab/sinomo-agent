//! The acknowledgements a retiring primary collects for its pending
//! membership handoffs, kept between maintenance ticks.
//!
//! A handoff's tick freezes and fences the retiring primary, sends the probes
//! that are due and returns without waiting for an answer. Each answer is its
//! own event: it is recorded here as it arrives and wakes the node's
//! maintenance, whose next tick continues the handoff with the
//! acknowledgements collected so far. It completes once they satisfy the
//! joint-majority rule and each member the handoff adds has acknowledged or
//! has no path from this node: the handoff is how an added member receives
//! the shard.
//!
//! An acknowledgement counts only for the handoff id and retiring-primary
//! fence (journal sequence and state fingerprint) of the probe it answers, so
//! keeping it across ticks cannot make it count for another handoff or prefix.
//!
//! Each member that has not acknowledged is in one of these states:
//!
//! - a probe is in flight: its answer, or the end of its call, is the event,
//!   however long the member takes;
//! - no path: this node's verdict for the member is no path, so the member is
//!   not awaited; the verdict changing back to a path wakes maintenance;
//! - due: every tick sends it a probe. A member whose last attempt ended
//!   without an acknowledgement also has a re-send timer, a fallback that
//!   wakes maintenance when no other event does; it starts at 250 ms and
//!   doubles to the network's liveness interval, with no cap on attempts.
//!
//! A member whose copy cannot hold the frozen prefix (it diverged, cannot be
//! read, or holds another prefix) is repaired from the frozen checkpoint
//! before its next probe, at once; one that rejects it again after a repair
//! waits for its re-send timer. Any other refusal, such as a promoted primary
//! that has not yet read the fenced handoff record, also waits for its
//! re-send timer.
//!
//! An entry lives while its handoff is pending with this node as the retiring
//! primary. It is dropped when the handoff completes, and when a tick finds the
//! handoff record gone or naming another handoff id or fence; dropping it ends
//! the calls and path watches it holds. Entries belong to no service, so they
//! never hold back a service's quiescence. They live in memory: after a
//! restart the next tick probes every member again, and members acknowledge a
//! repeated probe idempotently.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sinomo_core::local::SinomoDataDir;
use sinomo_core::node::NodeId;

use crate::service_state::DfsCancellationWaker;
use crate::{
    DfsFileSystemId, DfsMetadataAuthorityFanout, DfsMetadataAuthorityFanoutEvent,
    DfsMetadataJournalBatchResponse, DfsMetadataJournalBatchResult, DfsMetadataShardConfig,
    DfsMetadataShardId, DfsMetadataShardMembershipHandoffFence, DfsNetworkMessage,
    DfsWriteSetMemberReach,
};

/// The first re-send interval of a member whose attempt ended without an
/// acknowledgement; each further one doubles up to the network's liveness
/// interval.
const RESEND_FIRST: Duration = Duration::from_millis(250);

/// Who shares an entry.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum DfsHandoffAckOwner {
    /// The node's data root: every service of the node shares the entry.
    Node(PathBuf),
    /// A service that names no node keeps its own entries.
    Service(u64),
}

/// One shard's pending handoff, under the retiring primary's fence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DfsHandoffAckScope {
    pub(crate) owner: DfsHandoffAckOwner,
    pub(crate) file_system_id: DfsFileSystemId,
    pub(crate) shard_id: String,
    /// Names the handoff id with the fenced prefix.
    pub(crate) fence: DfsMetadataShardMembershipHandoffFence,
}

type Key = (DfsHandoffAckOwner, DfsFileSystemId, String);

impl DfsHandoffAckScope {
    fn key(&self) -> Key {
        (
            self.owner.clone(),
            self.file_system_id.clone(),
            self.shard_id.clone(),
        )
    }
}

/// What this tick does for the members that have not acknowledged.
#[derive(Debug, Default)]
pub(crate) struct DfsHandoffAckPlan {
    /// Members due a probe.
    pub(crate) probe: Vec<NodeId>,
    /// Members among `probe` that rejected the frozen prefix and are
    /// repaired before their probe.
    pub(crate) repair: BTreeSet<NodeId>,
    /// Members newly found with no path, whose path-back watch the caller
    /// starts with [`watch_path_back`].
    pub(crate) no_path: Vec<NodeId>,
}

/// How one attempt to a member ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DfsHandoffAckOutcome {
    /// The member durably holds the fenced prefix, and the promoted primary
    /// also its handoff marker.
    Acknowledged,
    /// The member's copy cannot hold the fenced prefix as it is.
    Rejected,
    /// The attempt ended with no acknowledgement and no such rejection.
    Unanswered,
}

/// The probe one call carries, to tell its answer.
#[derive(Clone, Debug)]
pub(crate) struct DfsHandoffProbe {
    pub(crate) request_id: String,
    pub(crate) shard_id: DfsMetadataShardId,
    pub(crate) journal_sequence: u64,
    /// The handoff id the promoted primary echoes once it holds the marker.
    pub(crate) confirmation_id: Option<String>,
}

impl DfsHandoffProbe {
    fn answer(&self, response: &DfsMetadataJournalBatchResponse) -> DfsHandoffAckOutcome {
        if response.request_id != self.request_id || response.shard_id != self.shard_id {
            return DfsHandoffAckOutcome::Unanswered;
        }
        match response.result {
            DfsMetadataJournalBatchResult::Applied
                if response.next_after_sequence == self.journal_sequence
                    && response.verified_prefix_only
                    && response.verified_authority_probe_id == self.confirmation_id =>
            {
                DfsHandoffAckOutcome::Acknowledged
            }
            DfsMetadataJournalBatchResult::Rejected { code, .. }
                if code.allows_snapshot_repair() =>
            {
                DfsHandoffAckOutcome::Rejected
            }
            DfsMetadataJournalBatchResult::Rejected { .. }
            | DfsMetadataJournalBatchResult::Applied => DfsHandoffAckOutcome::Unanswered,
        }
    }

    /// The outcome one call's completion reports, and the member's answer.
    fn outcome(
        &self,
        member: &NodeId,
        event: DfsMetadataAuthorityFanoutEvent,
    ) -> (
        DfsHandoffAckOutcome,
        Option<DfsMetadataJournalBatchResponse>,
    ) {
        let response = match event {
            DfsMetadataAuthorityFanoutEvent::Direct {
                result: Ok(response),
                ..
            } => Some(response),
            DfsMetadataAuthorityFanoutEvent::Routed {
                result: Ok(messages),
                ..
            } => messages
                .into_iter()
                .find_map(|message| match message.message {
                    DfsNetworkMessage::MetadataJournalBatchResponse(response)
                        if &message.source_node_id == member
                            && response.request_id == self.request_id =>
                    {
                        Some(response)
                    }
                    _ => None,
                }),
            _ => None,
        };
        match response {
            Some(response) => (self.answer(&response), Some(response)),
            None => (DfsHandoffAckOutcome::Unanswered, None),
        }
    }
}

struct PathBackWatch {
    _on_path_back: Arc<dyn Fn() + Send + Sync>,
    _watch: Option<crate::runtime_host::DfsPeerPathBackWatch>,
}

struct Member {
    /// The call whose answer is awaited.
    in_flight: Option<u64>,
    /// This node's verdict for the member was no path; set while its watch
    /// is being started.
    no_path: bool,
    path_back: Option<PathBackWatch>,
    /// The re-send timer's next interval.
    interval: Duration,
    needs_repair: bool,
    repaired: bool,
}

impl Default for Member {
    fn default() -> Self {
        Self {
            in_flight: None,
            no_path: false,
            path_back: None,
            interval: RESEND_FIRST,
            needs_repair: false,
            repaired: false,
        }
    }
}

impl Member {
    /// When the re-send timer of an attempt that ended at `now` fires.
    fn resend_at(&mut self, now: Instant) -> Instant {
        let at = now.checked_add(self.interval).unwrap_or(now);
        self.interval = self
            .interval
            .saturating_mul(2)
            .min(sinomo_core::network::DEFAULT_NETWORK_TIMEOUT);
        at
    }
}

/// The assignments whose acknowledgements activate a handoff.
struct Activation {
    retiring: DfsMetadataShardConfig,
    desired: DfsMetadataShardConfig,
}

struct Entry {
    fence: DfsMetadataShardMembershipHandoffFence,
    /// `None` until a tick names the assignments.
    activation: Option<Activation>,
    acknowledged: BTreeSet<NodeId>,
    members: BTreeMap<NodeId, Member>,
    /// The node whose maintenance an answer wakes.
    wake: Option<SinomoDataDir>,
    /// The calls in flight, each with what ends its watcher's wait.
    calls: BTreeMap<u64, DfsCancellationWaker>,
    /// When the armed re-send timer fires.
    timer_at: Option<Instant>,
}

impl Entry {
    fn new(fence: DfsMetadataShardMembershipHandoffFence, wake: Option<SinomoDataDir>) -> Self {
        Self {
            fence,
            activation: None,
            acknowledged: BTreeSet::new(),
            members: BTreeMap::new(),
            wake,
            calls: BTreeMap::new(),
            timer_at: None,
        }
    }

    /// Whether the acknowledgements recorded so far, with the retiring
    /// primary's own, let the handoff activate: they form a joint quorum, and
    /// each member the handoff adds has acknowledged or has no path from this
    /// node. An added member receives the shard through the handoff, and its
    /// replication cursor from an earlier membership says nothing about the
    /// copy it holds now.
    fn may_activate(&self) -> bool {
        let Some(activation) = self.activation.as_ref() else {
            return false;
        };
        let mut acknowledged = self.acknowledged.clone();
        acknowledged.insert(self.fence.primary_node_id.clone());
        let configured = |shard: &DfsMetadataShardConfig| {
            std::iter::once(shard.primary_node_id.clone())
                .chain(shard.replica_node_ids.iter().cloned())
                .collect::<BTreeSet<_>>()
        };
        let retiring = configured(&activation.retiring);
        crate::control_plane::metadata_shard_membership_handoff_acknowledgements_are_safe(
            &activation.retiring,
            &activation.desired,
            &acknowledged,
        ) && configured(&activation.desired)
            .difference(&retiring)
            .all(|added| {
                acknowledged.contains(added)
                    || self.members.get(added).is_some_and(|state| state.no_path)
            })
    }

    /// Arm the re-send timer for `at`, unless it already fires by then.
    fn arm_timer(&mut self, key: &Key, at: Instant) {
        let Some(data_dir) = self.wake.clone() else {
            return;
        };
        if self.timer_at.is_some_and(|armed| armed <= at) {
            return;
        }
        self.timer_at = Some(at);
        let key = key.clone();
        let fence = self.fence.clone();
        let spawned = std::thread::Builder::new()
            .name("sinomo-dfs-handoff-resend".into())
            .spawn(move || {
                std::thread::sleep(at.saturating_duration_since(Instant::now()));
                let due = with_entries(|entries| match entries.get_mut(&key) {
                    Some(entry) if entry.fence == fence && entry.timer_at == Some(at) => {
                        entry.timer_at = None;
                        true
                    }
                    _ => false,
                });
                if due {
                    crate::runtime_host::notify_daemon_dfs_maintenance_work(&data_dir);
                }
            });
        if spawned.is_err() {
            // Without the timer the member waits for the next tick.
            self.timer_at = None;
        }
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        // End every watcher's wait; it then drops its call.
        for waker in self.calls.values() {
            waker();
        }
    }
}

static ENTRIES: Mutex<BTreeMap<Key, Entry>> = Mutex::new(BTreeMap::new());
static NEXT_CALL: AtomicU64 = AtomicU64::new(1);
static NEXT_SERVICE: AtomicU64 = AtomicU64::new(1);

fn with_entries<R>(f: impl FnOnce(&mut BTreeMap<Key, Entry>) -> R) -> R {
    let mut entries = ENTRIES.lock().unwrap_or_else(|error| error.into_inner());
    f(&mut entries)
}

/// Run `f` on `scope`'s entry if it is for the same handoff and fence.
fn with_entry<R>(scope: &DfsHandoffAckScope, f: impl FnOnce(&Key, &mut Entry) -> R) -> Option<R> {
    let key = scope.key();
    with_entries(|entries| {
        entries
            .get_mut(&key)
            .filter(|entry| entry.fence == scope.fence)
            .map(|entry| f(&key, entry))
    })
}

/// A fresh owner for a service that names no node.
pub(crate) fn next_service_owner() -> u64 {
    NEXT_SERVICE.fetch_add(1, Ordering::Relaxed)
}

/// The acknowledgements collected for `scope`'s handoff and fence. Opens its
/// entry, replacing one kept for another handoff or fence of the shard.
/// `activation` names the retiring and desired assignments.
pub(crate) fn open(
    scope: &DfsHandoffAckScope,
    wake: Option<&SinomoDataDir>,
    activation: Option<(&DfsMetadataShardConfig, &DfsMetadataShardConfig)>,
) -> BTreeSet<NodeId> {
    let key = scope.key();
    with_entries(|entries| {
        if entries
            .get(&key)
            .is_none_or(|entry| entry.fence != scope.fence)
        {
            entries.insert(key.clone(), Entry::new(scope.fence.clone(), None));
        }
        let entry = entries.get_mut(&key).expect("entry opened above");
        if entry.wake.is_none() {
            entry.wake = wake.cloned();
        }
        if let Some((retiring, desired)) = activation {
            entry.activation = Some(Activation {
                retiring: retiring.clone(),
                desired: desired.clone(),
            });
        }
        entry.acknowledged.clone()
    })
}

/// Whether `scope`'s handoff may activate on the acknowledgements recorded
/// so far (see [`Entry::may_activate`]).
pub(crate) fn may_activate(scope: &DfsHandoffAckScope) -> bool {
    with_entry(scope, |_, entry| entry.may_activate()).unwrap_or(false)
}

/// The acknowledgements collected for `scope`'s handoff and fence.
pub(crate) fn acknowledged(scope: &DfsHandoffAckScope) -> BTreeSet<NodeId> {
    with_entry(scope, |_, entry| entry.acknowledged.clone()).unwrap_or_default()
}

/// Decide what this tick does for `members`, which have not acknowledged,
/// given this node's settled reach of each.
pub(crate) fn plan(
    scope: &DfsHandoffAckScope,
    members: &[NodeId],
    reach: impl Fn(&NodeId) -> DfsWriteSetMemberReach,
) -> DfsHandoffAckPlan {
    with_entry(scope, |_, entry| {
        let mut plan = DfsHandoffAckPlan::default();
        for node in members {
            if entry.acknowledged.contains(node) {
                continue;
            }
            let member = entry.members.entry(node.clone()).or_default();
            match reach(node) {
                // Not awaited, even with a probe in flight: its path coming
                // back wakes maintenance.
                DfsWriteSetMemberReach::NoPath => {
                    if !member.no_path {
                        member.no_path = true;
                        member.in_flight = None;
                        plan.no_path.push(node.clone());
                    }
                    continue;
                }
                DfsWriteSetMemberReach::Path if member.no_path => {
                    member.no_path = false;
                    member.path_back = None;
                }
                _ => {}
            }
            if member.no_path || member.in_flight.is_some() {
                continue;
            }
            if member.needs_repair {
                plan.repair.insert(node.clone());
            }
            plan.probe.push(node.clone());
        }
        plan
    })
    .unwrap_or_default()
}

/// Watch for `member`'s path to come back after a no-path verdict: its
/// return makes the member due and wakes maintenance.
pub(crate) fn watch_path_back(scope: &DfsHandoffAckScope, member: &NodeId) {
    let Some(data_dir) = with_entry(scope, |_, entry| entry.wake.clone()).flatten() else {
        return;
    };
    let on_path_back: Arc<dyn Fn() + Send + Sync> = Arc::new({
        let scope = scope.clone();
        let member = member.clone();
        move || path_came_back(&scope, &member)
    });
    // Started outside the entry lock: its callback takes that lock.
    let watch = crate::runtime_host::watch_peer_path_back_from_no_path(
        &data_dir,
        member.clone(),
        Arc::downgrade(&on_path_back),
    );
    with_entry(scope, |_, entry| {
        if let Some(waiting) = entry.members.get_mut(member).filter(|state| state.no_path) {
            waiting.path_back = Some(PathBackWatch {
                _on_path_back: on_path_back,
                _watch: watch,
            });
        }
    });
}

fn path_came_back(scope: &DfsHandoffAckScope, member: &NodeId) {
    let wake = with_entry(scope, |_, entry| {
        let waiting = entry
            .members
            .get_mut(member)
            .filter(|state| state.no_path)?;
        waiting.no_path = false;
        // Dropped after the lock: the watch is calling this callback.
        let watch = waiting.path_back.take();
        Some((entry.wake.clone(), watch))
    })
    .flatten();
    if let Some((Some(data_dir), _watch)) = wake {
        crate::runtime_host::notify_daemon_dfs_maintenance_work(&data_dir);
    }
}

/// Members that were repaired from the frozen checkpoint this tick.
pub(crate) fn note_repaired(scope: &DfsHandoffAckScope, members: &BTreeSet<NodeId>) {
    with_entry(scope, |_, entry| {
        for node in members {
            let member = entry.members.entry(node.clone()).or_default();
            member.needs_repair = false;
            member.repaired = true;
        }
    });
}

/// Record how an attempt to `member` ended: `call` names the call it
/// answers, `None` an attempt this tick sent and took the answer of. An
/// answer for another handoff or fence is not recorded.
pub(crate) fn record(
    scope: &DfsHandoffAckScope,
    call: Option<u64>,
    member: &NodeId,
    outcome: DfsHandoffAckOutcome,
) {
    let now = Instant::now();
    let wake = with_entry(scope, |key, entry| {
        if entry.acknowledged.contains(member) {
            return None;
        }
        // An acknowledgement counts whichever attempt it answers.
        if outcome == DfsHandoffAckOutcome::Acknowledged {
            entry.acknowledged.insert(member.clone());
            entry.members.remove(member);
            return entry.wake.clone();
        }
        let state = entry.members.entry(member.clone()).or_default();
        // A newer attempt is out, or the member has no path.
        if state.in_flight != call || state.no_path {
            return None;
        }
        state.in_flight = None;
        if outcome == DfsHandoffAckOutcome::Rejected && !state.repaired {
            state.needs_repair = true;
            return entry.wake.clone();
        }
        state.needs_repair |= outcome == DfsHandoffAckOutcome::Rejected;
        let at = state.resend_at(now);
        entry.arm_timer(key, at);
        None
    })
    .flatten();
    if let Some(data_dir) = wake {
        crate::runtime_host::notify_daemon_dfs_maintenance_work(&data_dir);
    }
}

/// Watch one probe call to `member`: its completion records the member's
/// answer, and the entry's drop ends the call.
pub(crate) fn watch_probe(
    scope: DfsHandoffAckScope,
    member: NodeId,
    probe: DfsHandoffProbe,
    mut fanout: DfsMetadataAuthorityFanout,
    on_answer: impl FnOnce(DfsHandoffAckOutcome, &DfsMetadataJournalBatchResponse) + Send + 'static,
) {
    let call = NEXT_CALL.fetch_add(1, Ordering::Relaxed);
    let waker = fanout.waker();
    let started = with_entry(&scope, |_, entry| {
        if entry.acknowledged.contains(&member) {
            return false;
        }
        entry.members.entry(member.clone()).or_default().in_flight = Some(call);
        entry.calls.insert(call, waker);
        true
    })
    .unwrap_or(false);
    if !started {
        // Dropping the fan-out ends the call.
        return;
    }
    let live = {
        let scope = scope.clone();
        move || with_entry(&scope, |_, entry| entry.calls.contains_key(&call)).unwrap_or(false)
    };
    let thread_scope = scope.clone();
    let thread_member = member.clone();
    let spawned = std::thread::Builder::new()
        .name("sinomo-dfs-handoff-ack".into())
        .spawn(move || {
            let outcome = loop {
                match fanout.next_event(None) {
                    Some(event) => break Some(probe.outcome(&thread_member, event)),
                    None if fanout.in_flight() == 0 => {
                        break Some((DfsHandoffAckOutcome::Unanswered, None));
                    }
                    // The entry was dropped: the call is no longer awaited.
                    None if !live() => break None,
                    None => {}
                }
            };
            drop(fanout);
            if let Some((outcome, response)) = outcome {
                if let Some(response) = response.as_ref() {
                    on_answer(outcome, response);
                }
                record(&thread_scope, Some(call), &thread_member, outcome);
            }
            with_entry(&thread_scope, |_, entry| {
                entry.calls.remove(&call);
            });
        });
    if spawned.is_err() {
        record(
            &scope,
            Some(call),
            &member,
            DfsHandoffAckOutcome::Unanswered,
        );
        with_entry(&scope, |_, entry| {
            entry.calls.remove(&call);
        });
    }
}

/// Drop `scope`'s entry: its handoff completed, or can no longer complete
/// under this fence.
pub(crate) fn drop_entry(scope: &DfsHandoffAckScope) {
    let key = scope.key();
    let dropped = with_entries(|entries| {
        if entries
            .get(&key)
            .is_some_and(|entry| entry.fence == scope.fence)
        {
            entries.remove(&key)
        } else {
            None
        }
    });
    drop(dropped);
}

/// Keep only the entries of `shards` whose handoff `pending` still names:
/// a handoff record that is gone, or names another handoff, abandons the
/// entry.
pub(crate) fn retain_pending(
    owner: &DfsHandoffAckOwner,
    shards: &BTreeSet<(DfsFileSystemId, String)>,
    pending: impl Fn(&DfsFileSystemId, &str, &str) -> bool,
) {
    let abandoned = with_entries(|entries| {
        let keys = entries
            .iter()
            .filter(|((entry_owner, file_system_id, shard_id), entry)| {
                entry_owner == owner
                    && shards.contains(&(file_system_id.clone(), shard_id.clone()))
                    && !pending(file_system_id, shard_id, &entry.fence.handoff_id)
            })
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        keys.into_iter()
            .filter_map(|key| entries.remove(&key))
            .collect::<Vec<_>>()
    });
    drop(abandoned);
}

/// Test support: the fence and acknowledgements of the entry `owner` keeps
/// for a shard.
#[cfg(test)]
pub(crate) fn entry_for_test(
    owner: &DfsHandoffAckOwner,
    file_system_id: &DfsFileSystemId,
    shard_id: &str,
) -> Option<(DfsMetadataShardMembershipHandoffFence, BTreeSet<NodeId>)> {
    with_entries(|entries| {
        entries
            .get(&(owner.clone(), file_system_id.clone(), shard_id.to_owned()))
            .map(|entry| (entry.fence.clone(), entry.acknowledged.clone()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fence(handoff_id: &str, journal_sequence: u64) -> DfsMetadataShardMembershipHandoffFence {
        DfsMetadataShardMembershipHandoffFence {
            handoff_id: handoff_id.into(),
            primary_node_id: NodeId::from_legacy_named("handoff-acks-primary").unwrap(),
            journal_sequence,
            state_fingerprint: format!("fingerprint-{journal_sequence}"),
        }
    }

    fn scope(owner: u64, fence: DfsMetadataShardMembershipHandoffFence) -> DfsHandoffAckScope {
        DfsHandoffAckScope {
            owner: DfsHandoffAckOwner::Service(owner),
            file_system_id: crate::sifs_file_system_id(),
            shard_id: "root".into(),
            fence,
        }
    }

    fn reachable(_: &NodeId) -> DfsWriteSetMemberReach {
        DfsWriteSetMemberReach::Unsettled
    }

    #[test]
    fn an_acknowledgement_counts_only_for_its_own_handoff_and_fence() {
        let owner = next_service_owner();
        let member = NodeId::from_legacy_named("handoff-acks-member").unwrap();
        let current = scope(owner, fence("handoff-a", 7));
        assert!(open(&current, None, None).is_empty());

        // Answers to probes for another handoff id, or for another prefix of
        // the same handoff, are not recorded.
        for other in [fence("handoff-b", 7), fence("handoff-a", 8)] {
            record(
                &scope(owner, other),
                None,
                &member,
                DfsHandoffAckOutcome::Acknowledged,
            );
        }
        assert!(acknowledged(&current).is_empty());

        record(&current, None, &member, DfsHandoffAckOutcome::Acknowledged);
        assert_eq!(acknowledged(&current), BTreeSet::from([member.clone()]));
        assert_eq!(
            acknowledged(&scope(owner, fence("handoff-a", 8))),
            BTreeSet::new()
        );

        // Opening another fence of the shard replaces the entry: the
        // acknowledgement of the old fence is gone and never counts again.
        let next = scope(owner, fence("handoff-a", 8));
        assert!(open(&next, None, None).is_empty());
        assert!(acknowledged(&current).is_empty());
        record(&current, None, &member, DfsHandoffAckOutcome::Acknowledged);
        assert!(acknowledged(&next).is_empty());
        drop_entry(&next);
    }

    #[test]
    fn the_entry_is_dropped_when_its_handoff_completes_or_is_abandoned() {
        let owner = next_service_owner();
        let member = NodeId::from_legacy_named("handoff-acks-lifetime-member").unwrap();
        let shards = BTreeSet::from([(crate::sifs_file_system_id(), "root".to_owned())]);
        let current = scope(owner, fence("handoff-lifetime", 3));
        let key = (current.file_system_id.clone(), current.shard_id.clone());

        // Completion drops the entry.
        open(&current, None, None);
        record(&current, None, &member, DfsHandoffAckOutcome::Acknowledged);
        drop_entry(&current);
        assert!(entry_for_test(&current.owner, &key.0, &key.1).is_none());

        // A record still naming the handoff keeps it; one that is gone, or
        // names another handoff, abandons it.
        open(&current, None, None);
        record(&current, None, &member, DfsHandoffAckOutcome::Acknowledged);
        retain_pending(&current.owner, &shards, |_, _, id| id == "handoff-lifetime");
        assert!(entry_for_test(&current.owner, &key.0, &key.1).is_some());
        retain_pending(&current.owner, &shards, |_, _, id| id == "handoff-other");
        assert!(entry_for_test(&current.owner, &key.0, &key.1).is_none());
        open(&current, None, None);
        retain_pending(&current.owner, &shards, |_, _, _| false);
        assert!(entry_for_test(&current.owner, &key.0, &key.1).is_none());
        assert!(
            acknowledged(&current).is_empty(),
            "an abandoned entry's acknowledgements never count again"
        );
    }

    #[test]
    fn a_member_is_due_on_each_tick_unless_it_acknowledged_or_has_no_path() {
        let owner = next_service_owner();
        let member = NodeId::from_legacy_named("handoff-acks-plan-member").unwrap();
        let current = scope(owner, fence("handoff-plan", 5));
        open(&current, None, None);
        let members = [member.clone()];
        assert_eq!(plan(&current, &members, reachable).probe, members);
        // An attempt that ended without an answer is sent again on the next
        // tick.
        record(&current, None, &member, DfsHandoffAckOutcome::Unanswered);
        assert_eq!(plan(&current, &members, reachable).probe, members);
        // A first rejection is repaired at once.
        record(&current, None, &member, DfsHandoffAckOutcome::Rejected);
        let repaired = plan(&current, &members, reachable);
        assert_eq!(repaired.probe, members);
        assert_eq!(repaired.repair, BTreeSet::from([member.clone()]));
        // A member with no path is not probed, and its watch is started once.
        let no_path = plan(&current, &members, |_| DfsWriteSetMemberReach::NoPath);
        assert!(no_path.probe.is_empty());
        assert_eq!(no_path.no_path, members);
        assert!(
            plan(&current, &members, |_| DfsWriteSetMemberReach::NoPath)
                .no_path
                .is_empty()
        );
        // An attempt it ends while it has no path schedules nothing.
        record(&current, Some(0), &member, DfsHandoffAckOutcome::Unanswered);
        assert!(
            plan(&current, &members, |_| DfsWriteSetMemberReach::NoPath)
                .probe
                .is_empty()
        );
        assert_eq!(
            plan(&current, &members, |_| DfsWriteSetMemberReach::Path).probe,
            members,
            "a path makes it due again"
        );
        // An acknowledgement, from whichever attempt, ends its probes.
        record(
            &current,
            Some(0),
            &member,
            DfsHandoffAckOutcome::Acknowledged,
        );
        assert_eq!(acknowledged(&current), BTreeSet::from([member.clone()]));
        assert!(plan(&current, &members, reachable).probe.is_empty());
        drop_entry(&current);
    }

    #[test]
    fn an_added_member_is_awaited_until_it_acknowledges_or_has_no_path() {
        let primary = NodeId::from_legacy_named("handoff-acks-primary").unwrap();
        let kept = NodeId::from_legacy_named("handoff-acks-kept-member").unwrap();
        let added = NodeId::from_legacy_named("handoff-acks-added-member").unwrap();
        let retiring = DfsMetadataShardConfig {
            file_system_id: crate::sifs_file_system_id(),
            shard_id: "root".into(),
            primary_node_id: primary,
            replica_node_ids: vec![kept.clone()],
            epoch: 3,
            assignment: crate::DfsMetadataShardAssignment::Root,
            default_policy: sinomo_core::DfsObjectPolicy::ReplicatedEventual,
        };
        let desired = DfsMetadataShardConfig {
            replica_node_ids: vec![kept.clone(), added.clone()],
            epoch: retiring.epoch + 1,
            ..retiring.clone()
        };
        let current = scope(next_service_owner(), fence("handoff-added", 4));
        open(&current, None, Some((&retiring, &desired)));
        assert!(!may_activate(&current));
        // The kept member's acknowledgement forms a joint quorum, but the
        // added member is still awaited, after an attempt that ended without
        // an answer and after a rejection alike.
        record(&current, None, &kept, DfsHandoffAckOutcome::Acknowledged);
        record(&current, None, &added, DfsHandoffAckOutcome::Unanswered);
        record(&current, None, &added, DfsHandoffAckOutcome::Rejected);
        assert!(!may_activate(&current));
        // A no-path verdict ends the wait; a path coming back restores it.
        plan(&current, std::slice::from_ref(&added), |_| {
            DfsWriteSetMemberReach::NoPath
        });
        assert!(may_activate(&current));
        plan(&current, std::slice::from_ref(&added), |_| {
            DfsWriteSetMemberReach::Path
        });
        assert!(!may_activate(&current));
        record(&current, None, &added, DfsHandoffAckOutcome::Acknowledged);
        assert!(may_activate(&current));
        drop_entry(&current);
    }
}

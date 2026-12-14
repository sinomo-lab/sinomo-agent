//! What requests a namespace jobs turn on a node besides its jobs' own
//! events, and the turn's request.
//!
//! A node's maintenance resumes the Running jobs of the shards its
//! configuration names it primary of. Two configuration events request a
//! jobs turn for named shards, so a job that can run here does not wait for
//! unrelated work:
//!
//! - A publication that names this node primary of a shard at an epoch it
//!   did not hold before requests the turn for that shard: a successor
//!   resumes the jobs its copy holds (see `watch_dfs_primary_assignments` in
//!   the runtime host).
//! - The next publication after a pass that could not read the
//!   configuration, and so resumed nothing, requests the turn for every shard
//!   that publication names this node primary of. The pass records that
//!   here; the publication takes the record.
//!
//! A jobs turn runs only the jobs pass, over the requested shards, under the
//! node's maintenance admission; it runs no other maintenance phase. The
//! request stays recorded until a pass over its shards runs to its end:
//!
//! - A pass that ends at its job bound after completing a job requests the
//!   turn again at once.
//! - A pass cut short by foreground work leaves the request, and the turn
//!   runs again once that work's admission is released.
//! - A pass that stops at a job's remote phase requests the turn again once
//!   that phase completes and the job's continuation hands off no further
//!   phase; a phase that fails ends the job's continuation by its own rule,
//!   and the turn's remaining shards wait for their next request, as do
//!   those of a continuation that fails.
//!
//! A job step that a shard's pending membership handoff refuses (the
//! retiring shard is frozen for it) changed nothing, and the handoff's end
//! is the event that lets it run. Whatever driver ran the step, the job's shards wait here for that
//! handoff, not for a request made at once: the first publication that no
//! longer shows the handoff pending, because it activated or was abandoned,
//! requests the jobs turn for them (see `watch_dfs_primary_assignments`).
//! The record reads the node's latest publication after it is made, so a
//! handoff that ended before it is seen at once.
//!
//! The records live in memory. After a restart the startup maintenance pass
//! reads the configuration again.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use sinomo_core::node::NodeId;

use crate::{DfsConfigurationSnapshot, DfsFileSystemId, DfsMetadataShardId};

static UNREADABLE: Mutex<BTreeSet<NodeId>> = Mutex::new(BTreeSet::new());

type Wake = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct Turns {
    /// The shards each node's next jobs turn runs over, by data root.
    requested: BTreeMap<PathBuf, BTreeSet<DfsMetadataShardId>>,
    /// The shards of a turn that stopped at a job's remote phase.
    continuing: BTreeMap<PathBuf, BTreeSet<DfsMetadataShardId>>,
    /// The maintenance loop's edge for each data root's jobs turn.
    wakes: BTreeMap<PathBuf, Wake>,
    /// The shards whose job steps a pending membership handoff refused, by
    /// data root and handoff.
    after_handoff: BTreeMap<PathBuf, BTreeMap<RefusingHandoff, BTreeSet<DfsMetadataShardId>>>,
    /// Each node's latest configuration publication, by data root.
    published: BTreeMap<PathBuf, Publication>,
}

/// A node's identity and its latest configuration publication.
type Publication = (NodeId, Arc<DfsConfigurationSnapshot>);

/// A shard's pending membership handoff that refused a job step.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct RefusingHandoff {
    file_system_id: DfsFileSystemId,
    shard_id: DfsMetadataShardId,
    handoff_id: String,
}

impl RefusingHandoff {
    /// The pending handoff of `file_system_id`'s shard that `message`, a job
    /// step's refusal, names: a retiring shard frozen for a handoff names
    /// the shard and the handoff. A refusal another node sent arrives as
    /// text. (A handoff parked for its members' catch-up is the handoff
    /// owner's own state; no request or step is refused with it.)
    pub(crate) fn in_refusal(file_system_id: &DfsFileSystemId, message: &str) -> Option<Self> {
        const FROZEN: &str = " is frozen for pending membership handoff ";
        let (before, after) = message.split_once(FROZEN)?;
        let shard_id = before
            .rsplit_once("metadata shard DfsMetadataShardId(\"")?
            .1
            .strip_suffix("\")")?;
        let handoff_id = after
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            .collect::<String>();
        (!shard_id.is_empty() && !shard_id.contains(char::is_whitespace) && !handoff_id.is_empty())
            .then(|| Self {
                file_system_id: file_system_id.clone(),
                shard_id: DfsMetadataShardId::new(shard_id),
                handoff_id,
            })
    }

    /// Whether `snapshot` still shows this handoff pending; `None` when it
    /// holds no readable authority for the shard.
    fn pending_in(&self, local: &NodeId, snapshot: &DfsConfigurationSnapshot) -> Option<bool> {
        let entries = snapshot.entries(crate::DFS_METADATA_AUTHORITY_PREFIX)?;
        let context = crate::metadata_replica_context_from_authority_entries(
            entries,
            local,
            &self.file_system_id,
            &self.shard_id,
        )
        .ok()?;
        let pending = context.and_then(|context| context.pending_membership_handoff);
        Some(pending.is_some_and(|pending| pending.handoff_id == self.handoff_id))
    }
}

static TURNS: Mutex<Option<Turns>> = Mutex::new(None);

fn with_turns<R>(f: impl FnOnce(&mut Turns) -> R) -> R {
    let mut turns = TURNS.lock().unwrap_or_else(|error| error.into_inner());
    f(turns.get_or_insert_with(Turns::default))
}

/// A jobs pass on `node` could not read its configuration.
pub(crate) fn note_configuration_unreadable(node: &NodeId) {
    UNREADABLE
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(node.clone());
}

/// Take `node`'s record of a pass that could not read its configuration.
/// Returns whether there was one.
pub(crate) fn take_configuration_unreadable(node: &NodeId) -> bool {
    UNREADABLE
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .remove(node)
}

/// Request a jobs turn over `shards` on the node at `root`, and wake its
/// maintenance loop's jobs turn.
pub(crate) fn request_jobs_turn(root: &Path, shards: impl IntoIterator<Item = DfsMetadataShardId>) {
    let shards = shards.into_iter().collect::<BTreeSet<_>>();
    if shards.is_empty() {
        return;
    }
    let wake = with_turns(|turns| {
        turns
            .requested
            .entry(root.to_path_buf())
            .or_default()
            .extend(shards);
        turns.wakes.get(root).cloned()
    });
    if let Some(wake) = wake {
        wake();
    }
}

/// Request a jobs turn over `shards` on the node at `root` while that node
/// runs: its maintenance loop is registered and its host is not stopping. A
/// release that the node's stop brings asks for nothing; after a restart the
/// startup maintenance pass resumes every Running job.
pub(crate) fn request_jobs_turn_while_running(
    root: &Path,
    shards: impl IntoIterator<Item = DfsMetadataShardId>,
) {
    let registered = with_turns(|turns| turns.wakes.contains_key(root));
    let stopping = crate::runtime_host::registered_dfs_runtime_host(
        &sinomo_core::local::SinomoDataDir::new(root),
    )
    .ok()
    .flatten()
    .is_some_and(|host| host.is_shutting_down());
    if registered && !stopping {
        request_jobs_turn(root, shards);
    }
}

/// Whether the node at `root` has a jobs turn requested.
pub(crate) fn jobs_turn_requested(root: &Path) -> bool {
    with_turns(|turns| turns.requested.contains_key(root))
}

/// Wake the jobs turn of the node at `root` if one is requested.
pub(crate) fn wake_requested_jobs_turn(root: &Path) {
    let wake = with_turns(|turns| {
        turns
            .requested
            .contains_key(root)
            .then(|| turns.wakes.get(root).cloned())
            .flatten()
    });
    if let Some(wake) = wake {
        wake();
    }
}

/// The requested shards of the node at `root`, taken for a pass. Dropping
/// the claim records them again unless the pass settles it.
pub(crate) fn take_requested_jobs_turn(root: &Path) -> DfsJobsTurnClaim {
    let shards = with_turns(|turns| turns.requested.remove(root).unwrap_or_default());
    DfsJobsTurnClaim {
        root: root.to_path_buf(),
        shards: Some(shards),
    }
}

/// The shards one jobs pass runs over, taken from their request.
#[derive(Debug)]
pub(crate) struct DfsJobsTurnClaim {
    root: PathBuf,
    shards: Option<BTreeSet<DfsMetadataShardId>>,
}

impl DfsJobsTurnClaim {
    pub(crate) fn shards(&self) -> &BTreeSet<DfsMetadataShardId> {
        self.shards.as_ref().expect("an unsettled claim")
    }

    /// The pass ran to its end.
    pub(crate) fn complete(mut self) {
        self.shards = None;
    }

    /// The pass ended at its job bound after completing a job: request the
    /// turn again at once.
    pub(crate) fn continue_now(mut self) {
        let shards = self.shards.take().unwrap_or_default();
        request_jobs_turn(&self.root, shards);
    }

    /// The pass stopped at a job's remote phase: request the turn again once
    /// that phase completes.
    pub(crate) fn continue_after_remote_phase(mut self) {
        let shards = self.shards.take().unwrap_or_default();
        with_turns(|turns| {
            turns
                .continuing
                .entry(self.root.clone())
                .or_default()
                .extend(shards)
        });
    }
}

impl Drop for DfsJobsTurnClaim {
    fn drop(&mut self) {
        // A pass cut short leaves its request; the admission release that
        // ends the foreground work wakes the turn again.
        if let Some(shards) = self.shards.take()
            && !shards.is_empty()
        {
            with_turns(|turns| {
                turns
                    .requested
                    .entry(self.root.clone())
                    .or_default()
                    .extend(shards)
            });
        }
    }
}

/// The remote phase a jobs pass on the node at `root` stopped at completed
/// (`completed`) or failed: the pass's shards are requested again, or left
/// for their next request.
pub(crate) fn remote_phase_ended(root: &Path, completed: bool) {
    let shards = with_turns(|turns| turns.continuing.remove(root));
    if completed && let Some(shards) = shards {
        request_jobs_turn(root, shards);
    }
}

/// The remote phase a jobs pass on the node at `root` stopped at completed,
/// and `handoff` refused the job's continuation: the pass's shards are
/// requested once that handoff ends.
pub(crate) fn remote_phase_refused_by_handoff(root: &Path, handoff: RefusingHandoff) {
    let shards = with_turns(|turns| turns.continuing.remove(root));
    if let Some(shards) = shards {
        request_jobs_turn_after_handoff(root, handoff, shards);
    }
}

/// `handoff` refused a job step on the node at `root`: request a jobs turn
/// over `shards` once that handoff ends.
pub(crate) fn request_jobs_turn_after_handoff(
    root: &Path,
    handoff: RefusingHandoff,
    shards: impl IntoIterator<Item = DfsMetadataShardId>,
) {
    let shards = shards.into_iter().collect::<BTreeSet<_>>();
    if shards.is_empty() {
        return;
    }
    #[cfg(test)]
    {
        *HANDOFF_WAIT_RECORDS
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(root.to_path_buf())
            .or_default() += 1;
    }
    let latest = with_turns(|turns| {
        turns
            .after_handoff
            .entry(root.to_path_buf())
            .or_default()
            .entry(handoff)
            .or_default()
            .extend(shards);
        turns.published.get(root).cloned()
    });
    // A publication taken before the record found nothing to request.
    if let Some((_, snapshot)) = latest {
        request_turns_after_ended_handoffs(root, &snapshot);
    }
}

/// The latest configuration publication of the node at `root`, if one was
/// seen.
pub(crate) fn latest_publication(root: &Path) -> Option<Arc<DfsConfigurationSnapshot>> {
    with_turns(|turns| {
        turns
            .published
            .get(root)
            .map(|(_, snapshot)| Arc::clone(snapshot))
    })
}

/// `snapshot` was published on the node `local` at `root`: the turns that
/// wait for a handoff it no longer shows pending are requested.
pub(crate) fn membership_handoffs_published(
    root: &Path,
    local: &NodeId,
    snapshot: &Arc<DfsConfigurationSnapshot>,
) {
    with_turns(|turns| {
        turns
            .published
            .insert(root.to_path_buf(), (local.clone(), Arc::clone(snapshot)))
    });
    request_turns_after_ended_handoffs(root, snapshot);
}

/// Request the turns at `root` that wait for a handoff `snapshot`, the
/// node's latest publication, no longer shows pending.
fn request_turns_after_ended_handoffs(root: &Path, snapshot: &DfsConfigurationSnapshot) {
    let (local, waiting) = with_turns(|turns| {
        let local = turns.published.get(root).map(|(local, _)| local.clone());
        let waiting = turns
            .after_handoff
            .get(root)
            .map(|waits| waits.keys().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        (local, waiting)
    });
    let Some(local) = local else {
        return;
    };
    let ended = waiting
        .into_iter()
        .filter(|handoff| handoff.pending_in(&local, snapshot) == Some(false))
        .collect::<Vec<_>>();
    if ended.is_empty() {
        return;
    }
    let shards = with_turns(|turns| {
        let Some(waits) = turns.after_handoff.get_mut(root) else {
            return BTreeSet::new();
        };
        let shards = ended
            .iter()
            .filter_map(|handoff| waits.remove(handoff))
            .flatten()
            .collect::<BTreeSet<_>>();
        if waits.is_empty() {
            turns.after_handoff.remove(root);
        }
        shards
    });
    #[cfg(test)]
    if !shards.is_empty() {
        *HANDOFF_TURN_REQUESTS
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(root.to_path_buf())
            .or_default() += 1;
    }
    request_jobs_turn(root, shards);
}

/// The node's watch of its configuration publications. Its end forgets the
/// node's latest publication and the turns that wait for a handoff there:
/// the node's next start runs every Running job again.
pub(crate) struct DfsPublicationWatch(PathBuf);

impl DfsPublicationWatch {
    pub(crate) fn new(root: &Path) -> Self {
        Self(root.to_path_buf())
    }
}

impl Drop for DfsPublicationWatch {
    fn drop(&mut self) {
        with_turns(|turns| {
            turns.published.remove(&self.0);
            turns.after_handoff.remove(&self.0);
        });
    }
}

/// The handoffs the node at `root` has turns waiting for.
#[cfg(test)]
pub(crate) fn handoff_waits(root: &Path) -> usize {
    with_turns(|turns| turns.after_handoff.get(root).map_or(0, BTreeMap::len))
}

#[cfg(test)]
static HANDOFF_WAIT_RECORDS: Mutex<BTreeMap<PathBuf, usize>> = Mutex::new(BTreeMap::new());

#[cfg(test)]
static HANDOFF_TURN_REQUESTS: Mutex<BTreeMap<PathBuf, usize>> = Mutex::new(BTreeMap::new());

/// How many jobs turns the end of a refusing handoff requested on the node
/// at `root`.
#[cfg(test)]
pub(crate) fn handoff_turn_requests(root: &Path) -> usize {
    HANDOFF_TURN_REQUESTS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(root)
        .copied()
        .unwrap_or(0)
}

/// How many refusals by a pending handoff the node at `root` has recorded.
#[cfg(test)]
pub(crate) fn handoff_wait_records(root: &Path) -> usize {
    HANDOFF_WAIT_RECORDS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(root)
        .copied()
        .unwrap_or(0)
}

/// The maintenance loop's edge for the jobs turn of the node at `root`.
/// Registration wakes it for a turn requested before it.
pub(crate) fn register_jobs_turn_wake(
    root: &Path,
    wake: impl Fn() + Send + Sync + 'static,
) -> DfsJobsTurnWakeRegistration {
    let wake: Wake = Arc::new(wake);
    let pending = with_turns(|turns| {
        turns.wakes.insert(root.to_path_buf(), Arc::clone(&wake));
        turns.requested.contains_key(root)
    });
    if pending {
        wake();
    }
    DfsJobsTurnWakeRegistration {
        root: root.to_path_buf(),
        wake,
    }
}

/// Unregisters its jobs-turn wake when dropped.
pub(crate) struct DfsJobsTurnWakeRegistration {
    root: PathBuf,
    wake: Wake,
}

impl Drop for DfsJobsTurnWakeRegistration {
    fn drop(&mut self) {
        with_turns(|turns| {
            if turns
                .wakes
                .get(&self.root)
                .is_some_and(|current| Arc::ptr_eq(current, &self.wake))
            {
                turns.wakes.remove(&self.root);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn a_publication_takes_an_unreadable_record_once() {
        let node = NodeId::from_legacy_named("job-triggers-unreadable").unwrap();
        let other = NodeId::from_legacy_named("job-triggers-other").unwrap();
        assert!(!take_configuration_unreadable(&node));
        note_configuration_unreadable(&node);
        assert!(
            !take_configuration_unreadable(&other),
            "the record is the node's"
        );
        assert!(take_configuration_unreadable(&node));
        assert!(!take_configuration_unreadable(&node));
    }

    fn shard(id: &str) -> DfsMetadataShardId {
        DfsMetadataShardId::new(id)
    }

    #[test]
    fn a_handoff_refusal_names_its_shard_and_handoff() {
        let fs = crate::sifs_file_system_id();
        let frozen = crate::MetadataBackendError::MembershipHandoffFrozen {
            shard_id: shard("root"),
            handoff_id: "01handoff".into(),
        };
        let refused = format!("DFS error: distributed DFS error: DFS error: {frozen}");
        assert_eq!(
            RefusingHandoff::in_refusal(&fs, &refused),
            Some(RefusingHandoff {
                file_system_id: fs.clone(),
                shard_id: shard("root"),
                handoff_id: "01handoff".into(),
            })
        );
        let busy = crate::DfsError::Busy {
            path: "/users/a".into(),
        };
        assert_eq!(RefusingHandoff::in_refusal(&fs, &busy.to_string()), None);
    }

    #[test]
    fn a_requested_turn_wakes_and_stays_until_its_pass_settles_it() {
        let root = PathBuf::from("/nonexistent/job-triggers-turn");
        request_jobs_turn(&root, [shard("users")]);
        let wakes = Arc::new(AtomicUsize::new(0));
        let _registration = register_jobs_turn_wake(&root, {
            let wakes = Arc::clone(&wakes);
            move || {
                wakes.fetch_add(1, Ordering::SeqCst);
            }
        });
        assert_eq!(wakes.load(Ordering::SeqCst), 1, "an earlier request");
        request_jobs_turn(&root, [shard("services")]);
        assert_eq!(wakes.load(Ordering::SeqCst), 2);

        // A pass cut short leaves the request.
        let claim = take_requested_jobs_turn(&root);
        assert_eq!(claim.shards().len(), 2);
        assert!(!jobs_turn_requested(&root));
        drop(claim);
        assert!(jobs_turn_requested(&root));

        // One that stops at a remote phase runs again when it completes.
        take_requested_jobs_turn(&root).continue_after_remote_phase();
        assert!(!jobs_turn_requested(&root));
        remote_phase_ended(&root, true);
        assert!(jobs_turn_requested(&root));
        assert_eq!(wakes.load(Ordering::SeqCst), 3);
        take_requested_jobs_turn(&root).continue_after_remote_phase();
        remote_phase_ended(&root, false);
        assert!(!jobs_turn_requested(&root), "a failed phase's own rule");

        // One at its bound runs again at once; one that ends settles it.
        request_jobs_turn(&root, [shard("users")]);
        take_requested_jobs_turn(&root).continue_now();
        assert!(jobs_turn_requested(&root));
        take_requested_jobs_turn(&root).complete();
        assert!(!jobs_turn_requested(&root));
        wake_requested_jobs_turn(&root);
        assert_eq!(wakes.load(Ordering::SeqCst), 5);
    }
}

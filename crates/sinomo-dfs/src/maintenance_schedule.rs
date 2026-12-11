//! When a node's DFS maintenance runs a full tick.
//!
//! Every source of maintenance work wakes maintenance on its own event, and
//! a woken tick runs at once: ticks have no minimum spacing. Only the node's
//! startup probe waits for its startup phase. Ticks run one at a time, and
//! the wakes that arrive while one runs coalesce into a single follow-up
//! tick. A tick that made progress continues at once while work it can serve
//! remains. A tick that completed with work still waiting runs again only on
//! that work's event. Only a failed tick or probe keeps a timer: a fallback
//! that doubles up to the network's liveness interval, with no cap on
//! attempts.

use crate::DfsPendingMaintenanceWork;
use sinomo_core::ClusterBootstrapState;
use std::time::{Duration, Instant};

/// The first fallback re-run of a maintenance tick or probe that failed.
pub const DFS_MAINTENANCE_FAILURE_RETRY_INITIAL: Duration = Duration::from_secs(5);
/// Consecutive failures double the fallback up to the network's liveness
/// interval, the period at which it re-examines its peers.
pub const DFS_MAINTENANCE_FAILURE_RETRY_MAX: Duration =
    sinomo_core::network::CLUSTER_NETWORK_PROBE_INTERVAL;
pub const DFS_MAINTENANCE_MEMBER_PHASE_SLOT: Duration = Duration::from_secs(20);
pub const DFS_MAINTENANCE_MEMBER_PHASE_WINDOW: Duration = Duration::from_secs(300);
pub const DFS_MAINTENANCE_NETWORK_STARTUP_GRACE: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DfsMaintenanceTickOutcome {
    Completed {
        reached_limit: bool,
    },
    /// Actual retained phase progress; the pass is still incomplete.
    Continued,
    Deferred,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DfsMaintenanceProbeDecision {
    /// Run a full tick now.
    pub trigger_maintenance: bool,
    /// Probe again then: set only while blocked mounted-mutation markers wait.
    pub next_probe_at: Option<Instant>,
}

pub fn dfs_maintenance_member_phase(state: &ClusterBootstrapState) -> Duration {
    let mut member_node_ids = state
        .members
        .iter()
        .filter(|member| member.state.is_authorized())
        .map(|member| member.node_id.clone())
        .collect::<Vec<_>>();
    if !member_node_ids.contains(&state.local_node_id) {
        member_node_ids.push(state.local_node_id.clone());
    }
    member_node_ids.sort();
    member_node_ids.dedup();
    let rank = member_node_ids
        .iter()
        .position(|node_id| node_id == &state.local_node_id)
        .unwrap_or_default();
    let member_count = u128::try_from(member_node_ids.len())
        .unwrap_or(u128::MAX)
        .max(1);
    let rank = u128::try_from(rank).unwrap_or(u128::MAX);
    let slot_nanos = DFS_MAINTENANCE_MEMBER_PHASE_SLOT
        .as_nanos()
        .min(DFS_MAINTENANCE_MEMBER_PHASE_WINDOW.as_nanos() / member_count);
    let phase_nanos = slot_nanos.saturating_mul(rank);
    Duration::from_nanos(u64::try_from(phase_nanos).unwrap_or(u64::MAX))
}

pub fn dfs_initial_maintenance_delay(
    member_phase: Duration,
    maintain_cluster_runtime: bool,
) -> Duration {
    if maintain_cluster_runtime {
        member_phase.saturating_add(DFS_MAINTENANCE_NETWORK_STARTUP_GRACE)
    } else {
        member_phase
    }
}

/// What a probe that found `work` runs: a full tick when the work triggers
/// one. Work that waits on an event leaves nothing scheduled, except blocked
/// mounted-mutation markers that no lease release unblocks, which are probed
/// again.
pub fn dfs_maintenance_probe_decision(
    observed_at: Instant,
    observed_at_unix_nanos: u64,
    work: &DfsPendingMaintenanceWork,
) -> DfsMaintenanceProbeDecision {
    let trigger_maintenance = work.should_trigger_background_maintenance();
    let next_probe_delay = (!trigger_maintenance)
        .then(|| {
            work.next_maintenance_deadline_unix_nanos().map(|retry_at| {
                Duration::from_nanos(retry_at.saturating_sub(observed_at_unix_nanos))
            })
        })
        .flatten();
    DfsMaintenanceProbeDecision {
        trigger_maintenance,
        next_probe_at: next_probe_delay
            .map(|delay| observed_at.checked_add(delay).unwrap_or(observed_at)),
    }
}

/// What follows a tick that ended with `outcome`, given the `work` its
/// post-tick probe found and whether a reconciliation request is still
/// retained. A tick continues at once only after progress: retained phase
/// progress, a pass that stopped at its bound with work left, or work due
/// after a handed-off read that a turn resumed past. Work that is still
/// pending without progress waits for its own event. A deferred tick waits
/// for the admission release it gave way to, or its fallback.
pub fn dfs_maintenance_completion_decision(
    outcome: DfsMaintenanceTickOutcome,
    observed_at: Instant,
    observed_at_unix_nanos: u64,
    work: &DfsPendingMaintenanceWork,
    reconciliation_retained: bool,
) -> DfsMaintenanceProbeDecision {
    // A completed turn may have resumed past the phases that run work due
    // after a handed-off read: the next turn runs it.
    let handed_off_read_due = work.due_handed_off_read_count > 0;
    let mut decision = dfs_maintenance_probe_decision(observed_at, observed_at_unix_nanos, work);
    let continues = match outcome {
        DfsMaintenanceTickOutcome::Completed { reached_limit } => {
            (reached_limit || handed_off_read_due)
                && (decision.trigger_maintenance || reconciliation_retained)
        }
        // A transient work probe can be empty while an owned placement
        // continuation remains. Resume that actual checkpoint, not a new
        // retry budget or a fabricated completed pass.
        DfsMaintenanceTickOutcome::Continued => true,
        DfsMaintenanceTickOutcome::Deferred => false,
    };
    decision.trigger_maintenance = continues;
    if continues {
        decision.next_probe_at = None;
    }
    decision
}

pub fn dfs_maintenance_probe_is_due(now: Instant, next_probe_at: Option<Instant>) -> bool {
    next_probe_at.is_some_and(|next_probe_at| now >= next_probe_at)
}

/// The fallback re-run of a maintenance tick or probe that failed: a re-send
/// timer, never a deadline. Each consecutive failure doubles its delay up to
/// [`DFS_MAINTENANCE_FAILURE_RETRY_MAX`]; there is no cap on attempts. A tick
/// or probe that succeeds starts the next failure at the initial delay.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DfsMaintenanceFailureRetry {
    next_delay: Duration,
}

impl Default for DfsMaintenanceFailureRetry {
    fn default() -> Self {
        Self {
            next_delay: DFS_MAINTENANCE_FAILURE_RETRY_INITIAL,
        }
    }
}

impl DfsMaintenanceFailureRetry {
    /// A failure at `failed_at`: when its fallback runs.
    pub fn after_failure(&mut self, failed_at: Instant) -> Instant {
        let retry_at = failed_at.checked_add(self.next_delay).unwrap_or(failed_at);
        self.next_delay = self
            .next_delay
            .saturating_mul(2)
            .min(DFS_MAINTENANCE_FAILURE_RETRY_MAX);
        retry_at
    }

    pub fn succeeded(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_incomplete_progress_resumes_even_when_the_queue_probe_is_empty() {
        let now = Instant::now();
        let continuation = dfs_maintenance_completion_decision(
            DfsMaintenanceTickOutcome::Continued,
            now,
            1_000_000_000,
            &DfsPendingMaintenanceWork::default(),
            false,
        );
        assert!(continuation.trigger_maintenance);
        let deferred = dfs_maintenance_completion_decision(
            DfsMaintenanceTickOutcome::Deferred,
            now,
            1_000_000_000,
            &DfsPendingMaintenanceWork::default(),
            true,
        );
        assert!(!deferred.trigger_maintenance);
    }

    #[test]
    fn idle_work_parks_and_actionable_work_runs_without_spacing() {
        let now = Instant::now();
        let idle = dfs_maintenance_probe_decision(
            now,
            1_000_000_000,
            &DfsPendingMaintenanceWork::default(),
        );
        assert_eq!(
            idle,
            DfsMaintenanceProbeDecision {
                trigger_maintenance: false,
                next_probe_at: None,
            }
        );

        let actionable = dfs_maintenance_probe_decision(
            now,
            1_000_000_000,
            &DfsPendingMaintenanceWork {
                pending_local_membership_handoff_count: 1,
                ..DfsPendingMaintenanceWork::default()
            },
        );
        assert!(
            actionable.trigger_maintenance,
            "it runs at once, however recently the last one ran"
        );
        assert_eq!(
            actionable.next_probe_at, None,
            "no re-probe while work is pending"
        );
    }

    #[test]
    fn a_completed_tick_with_waiting_work_waits_for_that_works_event() {
        let now = Instant::now();
        let waiting = DfsPendingMaintenanceWork {
            actionable_placement_reconciliation_count: 1,
            ..DfsPendingMaintenanceWork::default()
        };
        let completed = dfs_maintenance_completion_decision(
            DfsMaintenanceTickOutcome::Completed {
                reached_limit: false,
            },
            now,
            1_000_000_000,
            &waiting,
            true,
        );
        assert_eq!(
            completed,
            DfsMaintenanceProbeDecision {
                trigger_maintenance: false,
                next_probe_at: None,
            },
            "pending work without progress schedules nothing"
        );
    }

    #[test]
    fn only_a_mounted_scan_stopped_after_progress_probes_again() {
        let now = Instant::now();
        let observed = 1_000_000_000;
        let waiting_on_a_lease = DfsPendingMaintenanceWork {
            deferred_work_count: 1,
            mounted_mutation_live_count: 1,
            ..DfsPendingMaintenanceWork::default()
        };
        assert_eq!(
            dfs_maintenance_probe_decision(now, observed, &waiting_on_a_lease).next_probe_at,
            None,
            "a marker blocked by a lease waits for its release"
        );
        let awaiting_repair = DfsPendingMaintenanceWork {
            deferred_work_count: 1,
            mounted_mutation_awaiting_repair_count: 1,
            ..DfsPendingMaintenanceWork::default()
        };
        assert_eq!(
            dfs_maintenance_probe_decision(now, observed, &awaiting_repair).next_probe_at,
            None,
            "an entry awaiting an operator's repair waits for the repair"
        );
        let blocked = DfsPendingMaintenanceWork {
            deferred_work_count: 1,
            next_mounted_mutation_reprobe_unix_nanos: Some(observed),
            ..DfsPendingMaintenanceWork::default()
        };
        assert_eq!(
            dfs_maintenance_probe_decision(now, observed, &blocked).next_probe_at,
            Some(now),
            "a scan stopped at its bound after progress continues at once"
        );
        let blocked_and_actionable = DfsPendingMaintenanceWork {
            mounted_mutation_recoverable_exact_count: 1,
            ..blocked
        };
        assert_eq!(
            dfs_maintenance_probe_decision(now, observed, &blocked_and_actionable).next_probe_at,
            None,
            "the tick's own post-tick probe re-examines them"
        );
    }

    #[test]
    fn work_due_after_a_handed_off_read_continues_a_completed_turn_at_once() {
        let now = Instant::now();
        let work = DfsPendingMaintenanceWork {
            due_handed_off_read_count: 1,
            ..DfsPendingMaintenanceWork::default()
        };
        let completed = dfs_maintenance_completion_decision(
            DfsMaintenanceTickOutcome::Completed {
                reached_limit: false,
            },
            now,
            1_000_000_000,
            &work,
            false,
        );
        assert!(completed.trigger_maintenance);
        // A turn that could not run is not continued at once.
        let deferred = dfs_maintenance_completion_decision(
            DfsMaintenanceTickOutcome::Deferred,
            now,
            1_000_000_000,
            &work,
            false,
        );
        assert!(!deferred.trigger_maintenance);
    }

    #[test]
    fn a_bounded_pass_continues_for_its_work_or_retained_reconciliation() {
        let now = Instant::now();
        let bounded = DfsMaintenanceTickOutcome::Completed {
            reached_limit: true,
        };
        let work = DfsPendingMaintenanceWork {
            actionable_placement_reconciliation_count: 1,
            ..DfsPendingMaintenanceWork::default()
        };
        let idle = DfsPendingMaintenanceWork::default();
        let decide = |work: &DfsPendingMaintenanceWork, reconciliation| {
            dfs_maintenance_completion_decision(bounded, now, 1, work, reconciliation)
                .trigger_maintenance
        };
        assert!(decide(&work, false));
        assert!(decide(&idle, true));
        assert!(!decide(&idle, false));
    }

    #[test]
    fn a_failure_falls_back_on_a_doubling_timer_with_no_attempt_cap() {
        let now = Instant::now();
        let mut retry = DfsMaintenanceFailureRetry::default();
        let mut expected = DFS_MAINTENANCE_FAILURE_RETRY_INITIAL;
        for _ in 0..64 {
            assert_eq!(retry.after_failure(now), now + expected);
            expected = (expected * 2).min(DFS_MAINTENANCE_FAILURE_RETRY_MAX);
        }
        assert_eq!(
            retry.after_failure(now),
            now + DFS_MAINTENANCE_FAILURE_RETRY_MAX,
            "attempts never stop; the delay stops doubling at the liveness interval"
        );
        retry.succeeded();
        assert_eq!(
            retry.after_failure(now),
            now + DFS_MAINTENANCE_FAILURE_RETRY_INITIAL
        );
    }
}

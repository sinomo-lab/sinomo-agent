//! Bound the simultaneous foreign calls and payloads across *different*
//! shards on the same primary. A direct probe reserves room for its routed
//! alternative. Recovery has its own two-call window and replies never
//! enter this queue.
use super::*;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

const PEER_CALLS: usize = 8;
const PEER_BYTES: usize = 2
    * (DEFAULT_METADATA_JOURNAL_BATCH_BYTE_LIMIT
        + crate::content_store::INLINE_BLOB_SMALL_LIMIT_BYTES as usize);

#[derive(Clone, Copy, Debug, Default)]
struct Cost {
    calls: usize,
    bytes: usize,
}

#[derive(Debug, Default)]
pub(crate) struct PeerBudget {
    used: Mutex<BTreeMap<NodeId, Cost>>,
    returned: watch::Sender<()>,
}

#[derive(Debug)]
pub(in crate::service_replica) struct Reservation {
    scheduler: Arc<crate::DfsMutationScheduler>,
    costs: BTreeMap<NodeId, Cost>,
}

#[derive(Debug)]
pub(crate) struct CapacityWait {
    _scheduler: Arc<crate::DfsMutationScheduler>,
    changed: watch::Receiver<()>,
}

impl CapacityWait {
    pub(super) async fn wait(mut self) {
        let _ = self.changed.changed().await;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let budget = &self.scheduler.probe_budget;
        let mut used = budget.used.lock().unwrap_or_else(|e| e.into_inner());
        for (node, cost) in &self.costs {
            let active = used.get_mut(node).expect("active probe");
            active.calls -= cost.calls;
            active.bytes -= cost.bytes;
            if active.calls == 0 {
                used.remove(node);
            }
        }
        drop(used);
        if budget.returned.receiver_count() != 0 {
            budget.returned.send_replace(());
        }
    }
}

pub(in crate::service_replica) fn reserve(
    scheduler: Arc<crate::DfsMutationScheduler>,
    groups: &[DfsMetadataJournalBatchDirectGroup],
    outside: &BTreeSet<NodeId>,
) -> Result<Option<Reservation>, CapacityWait> {
    let mut costs = BTreeMap::new();
    for group in groups {
        let command = &group.command;
        let content = command
            .authority_probe
            .as_ref()
            .and_then(|p| p.holder_content.as_ref());
        let bytes = command
            .batch
            .journal_frames
            .iter()
            .fold(content.map_or(0, |c| c.bytes.len()), |total, f| {
                total.saturating_add(f.exact_bytes.len())
            });
        if bytes > PEER_BYTES {
            // The ordinary bounded catch-up owner handles oversized suffixes.
            return Ok(None);
        }
        for node in &group.target_node_ids {
            costs.insert(node.clone(), Cost { calls: 2, bytes });
        }
    }
    for node in outside {
        costs.insert(
            node.clone(),
            Cost {
                calls: 1,
                bytes: crate::content_store::INLINE_BLOB_SMALL_LIMIT_BYTES as usize,
            },
        );
    }
    reserve_all(scheduler, costs).map(Some)
}

fn reserve_all(
    scheduler: Arc<crate::DfsMutationScheduler>,
    costs: BTreeMap<NodeId, Cost>,
) -> Result<Reservation, CapacityWait> {
    let budget = &scheduler.probe_budget;
    let mut used = budget.used.lock().unwrap_or_else(|e| e.into_inner());
    // Never hold one peer's credits while waiting for another.
    if costs.iter().any(|(node, cost)| {
        used.get(node).is_some_and(|prior| {
            prior.calls + cost.calls > PEER_CALLS || prior.bytes + cost.bytes > PEER_BYTES
        })
    }) {
        return Err(CapacityWait {
            _scheduler: Arc::clone(&scheduler),
            changed: budget.returned.subscribe(),
        });
    }
    for (node, cost) in &costs {
        let active = used.entry(node.clone()).or_default();
        active.calls += cost.calls;
        active.bytes += cost.bytes;
    }
    if tracing::enabled!(target:"sinomo.perf",tracing::Level::TRACE) {
        let bytes = used.values().map(|v| v.bytes).sum::<usize>();
        let calls = used.values().map(|v| v.calls).sum::<usize>();
        drop(used);
        tracing::trace!(target:"sinomo.perf", in_flight_bytes=bytes, reserved_calls=calls, "DFS authority capacity");
    } else {
        drop(used);
    }
    Ok(Reservation { scheduler, costs })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn peer_budget_waits_without_holding_partial_reservations() {
        let owner = Arc::new(crate::DfsMutationScheduler::new());
        let full = NodeId::from_legacy_named("full").unwrap();
        let free = NodeId::from_legacy_named("free").unwrap();
        for limit in [
            Cost {
                calls: PEER_CALLS,
                bytes: 1,
            },
            Cost {
                calls: 1,
                bytes: PEER_BYTES,
            },
        ] {
            let reserve = |nodes: &[&NodeId], cost| {
                reserve_all(
                    Arc::clone(&owner),
                    nodes.iter().map(|n| ((*n).clone(), cost)).collect(),
                )
            };
            let held = reserve(&[&full], limit).unwrap();
            let blocked = reserve(&[&full, &free], Cost { calls: 1, bytes: 1 }).unwrap_err();
            let other = reserve(&[&free], limit).unwrap();
            drop(held);
            blocked.wait().await;
            assert!(reserve(&[&full, &free], Cost { calls: 1, bytes: 1 }).is_err());
            drop(other);
            drop(reserve(&[&full, &free], limit).unwrap());
            assert!(owner.probe_budget.used.lock().unwrap().is_empty());
        }
    }
}

//! Bound the simultaneous foreign calls and payloads across *different*
//! shards on the same primary. A direct probe reserves room for its routed
//! alternative. Recovery has its own two-call window and replies never
//! enter this queue.
use super::*;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

const PEER_CALLS: usize = 8;
const PEER_BYTES: usize = 2
    * (DEFAULT_METADATA_JOURNAL_BATCH_BYTE_LIMIT
        + crate::content_store::INLINE_BLOB_SMALL_LIMIT_BYTES as usize);

#[derive(Clone, Copy, Debug, Default)]
struct Cost {
    calls: usize,
    bytes: usize,
}

type Charges = BTreeMap<NodeId, Cost>;

#[derive(Debug, Default)]
struct Peers {
    used: Charges,
    pending: Vec<(Charges, oneshot::Sender<Reservation>)>,
}

impl Peers {
    fn charge(&mut self, costs: &Charges) -> bool {
        // Take all peers or none. A stalled target cannot consume capacity
        // on a different peer until the complete exchange can be scheduled.
        if costs.iter().any(|(node, cost)| {
            self.used.get(node).is_some_and(|prior| {
                prior.calls + cost.calls > PEER_CALLS || prior.bytes + cost.bytes > PEER_BYTES
            })
        }) {
            return false;
        }
        for (node, cost) in costs {
            let active = self.used.entry(node.clone()).or_default();
            active.calls += cost.calls;
            active.bytes += cost.bytes;
        }
        if tracing::enabled!(target: "sinomo.perf", tracing::Level::TRACE) {
            tracing::trace!(target: "sinomo.perf",
                in_flight_bytes = self.used.values().map(|v| v.bytes).sum::<usize>(),
                reserved_calls = self.used.values().map(|v| v.calls).sum::<usize>(),
                "DFS authority capacity");
        }
        true
    }
}

#[derive(Debug, Default)]
pub(crate) struct PeerBudget(Mutex<Peers>);

#[derive(Debug)]
pub(crate) struct Reservation {
    scheduler: Arc<crate::DfsMutationScheduler>,
    costs: Charges,
}

#[derive(Debug)]
pub(crate) struct CapacityWait {
    _scheduler: Arc<crate::DfsMutationScheduler>,
    granted: oneshot::Receiver<Reservation>,
}

impl CapacityWait {
    pub(super) async fn wait(self) -> InlineExchange {
        match self.granted.await {
            Ok(reservation) => InlineExchange::Granted(reservation),
            Err(_) => InlineExchange::Ready,
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut peers = self
            .scheduler
            .probe_budget
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for (node, cost) in &self.costs {
            let active = peers.used.get_mut(node).expect("active probe");
            active.calls -= cost.calls;
            active.bytes -= cost.bytes;
            if active.calls == 0 {
                peers.used.remove(node);
            }
        }
        // Grant each newly feasible request in registration order, before
        // a newer caller can steal the returned credits. Sending outside
        // the lock also handles a receiver departing after its grant.
        let mut ready = Vec::new();
        for (costs, sender) in std::mem::take(&mut peers.pending) {
            if sender.is_closed() {
                continue;
            }
            if peers.charge(&costs) {
                ready.push((costs, sender));
            } else {
                peers.pending.push((costs, sender));
            }
        }
        drop(peers);
        for (costs, sender) in ready {
            let _ = sender.send(Reservation {
                scheduler: Arc::clone(&self.scheduler),
                costs,
            });
        }
    }
}

pub(in crate::service_replica) fn reserve(
    scheduler: Arc<crate::DfsMutationScheduler>,
    groups: &[DfsMetadataJournalBatchDirectGroup],
    outside: &BTreeSet<NodeId>,
    granted: Option<Reservation>,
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
        // The body may travel on both routes simultaneously if the
        // direct upload stalls. Both calls already have a reserved slot.
        let bytes = bytes.saturating_mul(2);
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
    // The cut can move while the caller waits. The old grant gives no
    // authority and only pays for the peers and bytes it actually covers.
    if let Some(lease) = granted
        && Arc::ptr_eq(&scheduler, &lease.scheduler)
        && costs.iter().all(|(peer, needed)| {
            lease
                .costs
                .get(peer)
                .is_some_and(|prior| prior.calls >= needed.calls && prior.bytes >= needed.bytes)
        })
    {
        return Ok(Some(lease));
    }
    reserve_all(scheduler, costs).map(Some)
}

fn reserve_all(
    scheduler: Arc<crate::DfsMutationScheduler>,
    costs: Charges,
) -> Result<Reservation, CapacityWait> {
    let mut peers = scheduler
        .probe_budget
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !peers.charge(&costs) {
        let (sender, granted) = oneshot::channel();
        peers.pending.retain(|(_, tx)| !tx.is_closed());
        peers.pending.push((costs, sender));
        drop(peers);
        return Err(CapacityWait {
            _scheduler: scheduler,
            granted,
        });
    }
    drop(peers);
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
            let blocked = reserve(&[&full, &free], limit).unwrap_err();
            let other = reserve(&[&free], limit).unwrap();
            drop(held);
            // Waiting for two peers never consumed just the first.
            drop(reserve(&[&full], limit).unwrap());
            drop(other);
            let cancelled = reserve(&[&full], limit).unwrap_err();
            let next = reserve(&[&full], limit).unwrap_err();
            drop(cancelled);
            // The released credits already belong to the older operation
            // even before it resumes. Losing that waiter returns the grant.
            assert!(reserve(&[&free], limit).is_err());
            drop(blocked);
            let InlineExchange::Granted(slot) = next.wait().await else {
                panic!("no grant")
            };
            assert!(reserve(&[&full], limit).is_err());
            drop(slot);
            drop(reserve(&[&full, &free], limit).unwrap());
            let peers = owner.probe_budget.0.lock().unwrap();
            assert!(peers.used.is_empty() && peers.pending.is_empty());
        }
    }
}

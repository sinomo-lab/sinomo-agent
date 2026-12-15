//! The held-write re-send's record watch, on a configuration watch whose
//! publications the test makes. A daemon-backed requester can send under a
//! record newer than its node's publication, which then lags it.

use super::*;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// The bound on every wait the test makes for the watch.
const BOUND: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Publication {
    /// The filesystem's shards; `None` before the first publication, when
    /// the watch cannot tell.
    shards: Option<Vec<DfsMetadataShardConfig>>,
    /// Advances on every publication.
    generation: u64,
    /// The publication the watch last read its record from.
    read: u64,
    /// The publication the watch had read when it last began to wait.
    decided: Option<u64>,
    /// The watch ended the send.
    ended: bool,
    woken: bool,
}

#[derive(Clone, Default)]
struct Published(Arc<(Mutex<Publication>, Condvar)>);

impl Published {
    fn holding(record: DfsMetadataShardConfig) -> Self {
        let published = Self::default();
        published.publish(record);
        published
    }

    fn state(&self) -> MutexGuard<'_, Publication> {
        self.0.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn publish(&self, record: DfsMetadataShardConfig) -> u64 {
        self.publish_shards(vec![record])
    }

    fn publish_shards(&self, shards: Vec<DfsMetadataShardConfig>) -> u64 {
        let mut state = self.state();
        state.shards = Some(shards);
        state.generation += 1;
        self.0.1.notify_all();
        state.generation
    }

    fn note_ended(&self) {
        self.state().ended = true;
        self.0.1.notify_all();
    }

    /// Wait until the watch has decided on publication `generation`: it has
    /// read it and waits for the next one, or it has ended the send. Returns
    /// whether the send is still on.
    fn decided(&self, generation: u64) -> bool {
        let started = Instant::now();
        let mut state = self.state();
        while !state.ended && state.decided.is_none_or(|decided| decided < generation) {
            let remaining = BOUND
                .checked_sub(started.elapsed())
                .expect("the watch reads each publication");
            state = self
                .0
                .1
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        !state.ended
    }

    /// Wait until the watch has ended the send.
    fn ended(&self) -> bool {
        let started = Instant::now();
        let mut state = self.state();
        while !state.ended {
            let Some(remaining) = BOUND.checked_sub(started.elapsed()) else {
                return false;
            };
            state = self
                .0
                .1
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    fn watch(&self) -> Box<dyn crate::DfsConfigurationChangeWatch> {
        let seen = self.state().generation;
        Box::new(PublishedWatch {
            published: self.clone(),
            seen,
        })
    }
}

struct PublishedWatch {
    published: Published,
    seen: u64,
}

impl crate::DfsConfigurationChangeWatch for PublishedWatch {
    fn wait_for_change(&mut self, wait: Duration) -> Result<bool, sinomo_core::kv::KvError> {
        let ready = &self.published.0.1;
        let mut state = self.published.state();
        state.decided = Some(state.read);
        ready.notify_all();
        let end = Instant::now().checked_add(wait);
        while state.generation == self.seen && !state.woken {
            state = match end {
                Some(end) => match end.checked_duration_since(Instant::now()) {
                    Some(remaining) => {
                        ready
                            .wait_timeout(state, remaining)
                            .unwrap_or_else(PoisonError::into_inner)
                            .0
                    }
                    None => return Ok(false),
                },
                None => ready.wait(state).unwrap_or_else(PoisonError::into_inner),
            };
        }
        state.woken = false;
        let changed = state.generation != self.seen;
        self.seen = state.generation;
        Ok(changed)
    }

    fn waker(&self) -> Arc<dyn Fn() + Send + Sync> {
        let published = self.published.clone();
        Arc::new(move || {
            published.state().woken = true;
            published.0.1.notify_all();
        })
    }

    fn held_shard_records(
        &self,
        file_system_id: &DfsFileSystemId,
    ) -> Option<Vec<DfsMetadataShardConfig>> {
        let mut state = self.published.state();
        state.read = state.generation;
        state.shards.clone().map(|shards| {
            shards
                .into_iter()
                .filter(|shard| shard.file_system_id == *file_system_id)
                .collect()
        })
    }
}

fn record(epoch: u64, primary: &str, replicas: &[&str]) -> DfsMetadataShardConfig {
    DfsMetadataShardConfig {
        file_system_id: crate::sifs_file_system_id(),
        shard_id: "resend-record-watch".into(),
        primary_node_id: NodeId::from_legacy_named(primary).unwrap(),
        replica_node_ids: replicas
            .iter()
            .map(|replica| NodeId::from_legacy_named(*replica).unwrap())
            .collect(),
        epoch,
        assignment: crate::DfsMetadataShardAssignment::Root,
        default_policy: DfsObjectPolicy::ReplicatedEventual,
    }
}

/// A send made under a record newer than the requester's publication is not
/// ended by that lagging publication, nor by a publication of the same
/// record or of a change that keeps its epoch. A publication at a higher
/// epoch ends it.
#[test]
fn a_held_resend_ends_only_on_a_strictly_newer_record() {
    let sent_under = record(3, "resend-b", &["resend-a", "resend-c"]);
    // The requester read epoch 3 through its own client; its node's
    // publication still holds epoch 2 at the old primary.
    let published = Published::holding(record(2, "resend-a", &["resend-b", "resend-c"]));
    let ended = crate::DfsCancellationFlag::new();
    let on_end: crate::service_state::DfsCancellationWaker = {
        let published = published.clone();
        Arc::new(move || published.note_ended())
    };
    let _on_end = ended.register_waker(&on_end);
    let watch = DfsResendRecordWatch::start(published.watch(), sent_under.clone(), ended.clone());
    assert!(
        published.decided(1),
        "a publication that lags the record does not end the send"
    );
    let same = published.publish(sent_under.clone());
    assert!(
        published.decided(same),
        "the same record does not end the send"
    );
    let replicas = published.publish(record(3, "resend-b", &["resend-c", "resend-d"]));
    assert!(
        published.decided(replicas),
        "a change that keeps the epoch does not end the send"
    );
    published.publish(record(4, "resend-c", &["resend-b", "resend-d"]));
    assert!(
        published.ended(),
        "a record at a higher epoch ends the send"
    );
    assert!(ended.is_cancelled());
    drop(watch);
}

/// A send whose shard the requester's publication no longer holds, after a
/// publication held it at or past the record the send was sent under, is
/// ended, as one whose shard moved to a higher epoch. A watch that cannot
/// tell, holding no publication yet, and a publication without the shard
/// before any caught up with the record leave the send on.
#[test]
fn a_held_resend_ends_when_its_shard_is_gone_not_while_unknown() {
    let sent_under = record(3, "resend-b", &["resend-a", "resend-c"]);
    let published = Published::default();
    let ended = crate::DfsCancellationFlag::new();
    let on_end: crate::service_state::DfsCancellationWaker = {
        let published = published.clone();
        Arc::new(move || published.note_ended())
    };
    let _on_end = ended.register_waker(&on_end);
    let watch = DfsResendRecordWatch::start(published.watch(), sent_under.clone(), ended.clone());
    assert!(
        published.decided(0),
        "a watch that cannot tell does not end the send"
    );
    let other = DfsMetadataShardConfig {
        shard_id: "resend-other".into(),
        ..record(5, "resend-a", &[])
    };
    let behind = published.publish_shards(vec![other.clone()]);
    assert!(
        published.decided(behind),
        "a publication without the shard before one caught up with the record does not end the send"
    );
    let kept = published.publish_shards(vec![other.clone(), sent_under]);
    assert!(
        published.decided(kept),
        "a publication that keeps the shard's record does not end the send"
    );
    published.publish_shards(vec![other]);
    assert!(
        published.ended(),
        "a publication without the shard ends the send"
    );
    assert!(ended.is_cancelled());
    drop(watch);
}

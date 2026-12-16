//! What background owners' authority preflights did, by data root and
//! owner, for tests: how often a preflight found the local publication
//! pending and waited for it, how often such a wait ended, and what each
//! pass of the default DFS reconciliation reactor returned.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// The owner whose authority preflight is observed.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Site {
    /// A default DFS reconciliation pass.
    Reconciliation,
    /// The first preflight of a maintenance turn.
    MaintenanceTurn,
    /// The warm before the Main maintenance service's global admission.
    MainMaintenance,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Observed {
    /// Preflights that found the publication pending and waited for it.
    pub(crate) waits: usize,
    /// Those of the waits that ended.
    pub(crate) ended: usize,
    /// What each reconciliation pass returned: `None` for success, else its
    /// error.
    pub(crate) steps: Vec<Option<String>>,
}

static OBSERVED: Mutex<BTreeMap<(PathBuf, Site), Observed>> = Mutex::new(BTreeMap::new());
static CHANGED: Condvar = Condvar::new();

fn update(root: &Path, site: Site, change: impl FnOnce(&mut Observed)) {
    let mut observed = OBSERVED.lock().unwrap_or_else(|error| error.into_inner());
    change(observed.entry((root.to_path_buf(), site)).or_default());
    CHANGED.notify_all();
}

pub(crate) fn observed(root: &Path, site: Site) -> Observed {
    OBSERVED
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(&(root.to_path_buf(), site))
        .cloned()
        .unwrap_or_default()
}

/// Wait at most `bound` until `done` holds of what `root`'s `site` did:
/// `Ok` with it once it does, else `Err` with it.
pub(crate) fn wait_until(
    root: &Path,
    site: Site,
    bound: Duration,
    done: impl Fn(&Observed) -> bool,
) -> Result<Observed, Observed> {
    let key = (root.to_path_buf(), site);
    let end = Instant::now() + bound;
    let mut observed = OBSERVED.lock().unwrap_or_else(|error| error.into_inner());
    loop {
        let current = observed.get(&key).cloned().unwrap_or_default();
        if done(&current) {
            return Ok(current);
        }
        let Some(left) = end.checked_duration_since(Instant::now()) else {
            return Err(current);
        };
        observed = CHANGED
            .wait_timeout(observed, left)
            .unwrap_or_else(|error| error.into_inner())
            .0;
    }
}

/// Await `preflight`, noting at `root`'s `site` whether it found the
/// publication pending, and when that wait ended.
pub(crate) async fn observe<F: std::future::Future>(
    root: PathBuf,
    site: Site,
    preflight: F,
) -> F::Output {
    let mut preflight = std::pin::pin!(preflight);
    let mut waited = false;
    let output = std::future::poll_fn(|context| {
        let poll = preflight.as_mut().poll(context);
        if poll.is_pending() && !waited {
            waited = true;
            update(&root, site, |observed| observed.waits += 1);
        }
        poll
    })
    .await;
    if waited {
        update(&root, site, |observed| observed.ended += 1);
    }
    output
}

pub(crate) fn note_step(root: &Path, site: Site, error: Option<String>) {
    update(root, site, |observed| observed.steps.push(error));
}

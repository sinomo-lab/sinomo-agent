//! Durable coordinator intent. The target still owns activation and authority;
//! this journal only preserves the exact request across CLI interruptions.
use crate::{
    ClusterRolloutBinaryManifest, RolloutError, SelfRolloutPaths, read_object, write_object,
};
use serde::{Deserialize, Serialize};
use sinomo_core::{ClusterEndpointRecord, Id, node::NodeId};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloutArtifactSource {
    pub artifact_id: String,
    pub path: PathBuf,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloutCoordinatorTarget {
    pub node_id: NodeId,
    pub address: String,
    pub endpoint: Option<ClusterEndpointRecord>,
    pub restart_endpoints: Vec<ClusterEndpointRecord>,
    pub was_voter: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<sinomo_build::BuildTarget>,
    pub manifest: ClusterRolloutBinaryManifest,
    pub artifacts: Vec<RolloutArtifactSource>,
    pub submitted: bool,
    pub verified: bool,
}

/// Frozen inputs and the selection made before any target inventory RPC.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CoordinatorInput {
    Repository,
    NativeModule(String),
    Source,
    Binary(ClusterRolloutBinaryManifest),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MemberProgress {
    AwaitingInventory,
    Applying,
    Verified,
    NoInstallation,
    Superseded,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NativeActivationReceipt {
    pub module: String,
    pub hash: String,
    pub source: String,
    pub requested_at: String,
    pub was_voter: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum AppliedComponent {
    ActiveNative(String),
    CachedNative(String),
    Declarative(String),
    DesktopRelease(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestedRolloutMember {
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub components: std::collections::BTreeMap<String, AppliedComponent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_activation: Option<NativeActivationReceipt>,
    pub address: String,
    pub node_id: Option<NodeId>,
    pub endpoint: Option<ClusterEndpointRecord>,
    pub routed: bool,
    pub awaiting_reconnect: bool,
    pub progress: MemberProgress,
    pub last_verified_revision: Option<String>,
    pub detail: Option<String>,
}

impl RequestedRolloutMember {
    pub fn settled(&self) -> bool {
        matches!(
            self.progress,
            MemberProgress::Verified | MemberProgress::NoInstallation | MemberProgress::Superseded
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloutSelection {
    pub generation: u64,
    pub input: CoordinatorInput,
    pub revision: String,
    pub members: Vec<RequestedRolloutMember>,
    pub host_override: Option<String>,
    pub port: u16,
    pub shadow_port: u16,
    pub rust_target: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RolloutCoordinatorPlan {
    pub schema_version: u32,
    #[serde(default)]
    pub cancelled: bool,
    pub id: String,
    pub cluster_id: Id,
    pub source_repo: PathBuf,
    pub source_revision: Option<String>,
    pub targets: Vec<RolloutCoordinatorTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<RolloutSelection>,
}

impl RolloutCoordinatorPlan {
    pub fn complete(&self) -> bool {
        self.selection
            .as_ref()
            .map_or(!self.targets.is_empty(), |selection| {
                !selection.members.is_empty()
                    && selection
                        .members
                        .iter()
                        .all(RequestedRolloutMember::settled)
            })
            && self.targets.iter().all(|target| target.verified)
    }

    pub fn validate(&self) -> Result<(), RolloutError> {
        crate::validate_rollout_upload_component("coordinator id", &self.id)?;
        let supported = match (&self.selection, self.schema_version) {
            (None, 1) => !self.targets.is_empty(),
            (Some(selection), 2) => {
                if let CoordinatorInput::Binary(manifest) = &selection.input {
                    crate::validate_rollout_binary_manifest(manifest)?;
                }
                let revision_ok = match &selection.input {
                    CoordinatorInput::Binary(manifest) => {
                        selection.revision
                            == format!(
                                "blake3:{}",
                                manifest
                                    .binary
                                    .blake3
                                    .iter()
                                    .map(|b| format!("{b:02x}"))
                                    .collect::<String>()
                            )
                    }
                    _ => {
                        matches!(selection.revision.len(), 40 | 64)
                            && selection.revision.bytes().all(|b| b.is_ascii_hexdigit())
                    }
                };
                selection.generation > 0
                    && revision_ok
                    && !selection.members.is_empty()
                    && selection.members.iter().all(|m| {
                        !m.address.is_empty()
                            && (!m.routed || m.node_id.is_some())
                            && (!m.settled() || m.native_activation.is_none())
                    })
            }
            _ => false,
        };
        if !supported {
            return Err(RolloutError::InvalidArtifact {
                detail: "unsupported or empty rollout coordinator plan".into(),
            });
        }
        let mut nodes = std::collections::BTreeSet::new();
        for target in &self.targets {
            crate::validate_rollout_binary_manifest(&target.manifest)?;
            if self.selection.as_ref().is_some_and(|s| {
                !s.members
                    .iter()
                    .any(|m| m.node_id.as_ref() == Some(&target.node_id))
                    || target.manifest.upload_id != format!("{}-{}", self.id, target.node_id)
            }) {
                return Err(RolloutError::InvalidArtifact {
                    detail: "upload is outside its saved rollout selection".into(),
                });
            }
            if !nodes.insert(&target.node_id)
                || target
                    .endpoint
                    .as_ref()
                    .is_some_and(|endpoint| endpoint.node_id != target.node_id)
            {
                return Err(RolloutError::InvalidArtifact {
                    detail: "duplicate or mismatched rollout target identity".into(),
                });
            }
            let expected = std::iter::once(&target.manifest.binary)
                .chain(
                    target
                        .manifest
                        .native_dylib_modules
                        .iter()
                        .map(|module| &module.artifact),
                )
                .map(|artifact| artifact.artifact_id.as_str())
                .collect::<std::collections::BTreeSet<_>>();
            let actual = target
                .artifacts
                .iter()
                .map(|artifact| artifact.artifact_id.as_str())
                .collect::<std::collections::BTreeSet<_>>();
            if expected != actual || actual.len() != target.artifacts.len() {
                return Err(RolloutError::InvalidArtifact {
                    detail: "coordinator artifact sources do not match manifest".into(),
                });
            }
        }
        Ok(())
    }
}

pub fn rollout_coordinator_plan_path(
    paths: &SelfRolloutPaths,
    id: &str,
) -> Result<PathBuf, RolloutError> {
    crate::validate_rollout_upload_component("coordinator id", id)?;
    Ok(paths.root.join("coordinator").join(format!("{id}.sobj")))
}

/// Keep replay inputs independent of a mutable operator build directory.
/// Source-build caches may already be immutable, but prebuilt paths need the
/// same guarantee when a coordinator is resumed after another local build.
pub fn cache_rollout_coordinator_artifact(
    paths: &SelfRolloutPaths,
    source: &Path,
    spec: &crate::ClusterRolloutUploadArtifactSpec,
) -> Result<PathBuf, RolloutError> {
    let digest: [u8; 32] =
        spec.blake3
            .as_slice()
            .try_into()
            .map_err(|_| RolloutError::InvalidArtifact {
                detail: "invalid coordinator artifact digest".into(),
            })?;
    let directory = paths.root.join("coordinator/artifacts");
    fs::create_dir_all(&directory).map_err(|error| io_error(&directory, error))?;
    let destination = directory.join(blake3::Hash::from_bytes(digest).to_hex().as_str());
    let validate = |path: &Path| -> Result<(), RolloutError> {
        if fs::metadata(path)
            .map_err(|error| io_error(path, error))?
            .len()
            != spec.total_bytes
            || crate::binary_ingress::rollout_file_blake3(path)? != spec.blake3
        {
            return Err(RolloutError::InvalidArtifact {
                detail: "coordinator artifact changed after manifest preparation".into(),
            });
        }
        Ok(())
    };
    if !destination.exists() {
        let temporary = destination.with_extension(format!("{}.part", Id::generate()));
        let _cleanup = sinomo_core::storage::scratch::ScratchPath::new(temporary.clone());
        let mut input = fs::File::open(source).map_err(|error| io_error(source, error))?;
        let mut output = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| io_error(&temporary, error))?;
        // Independent replay custody must not retain an artifact-sized dirty
        // cache beside the live main/shadow processes. Sync completed ranges
        // before advising their cache away; the immutable bytes and final
        // durability/validation checks remain unchanged.
        let mut copied_offset = 0_u64;
        loop {
            // Keep std's file-copy specialization, including filesystem clone
            // support, while bounding each range's cache/writeback lifetime.
            let copied = std::io::copy(
                &mut std::io::Read::take(&mut input, 64 * 1024 * 1024),
                &mut output,
            )
            .map_err(|error| io_error(&temporary, error))?;
            if copied == 0 {
                break;
            }
            output
                .sync_data()
                .map_err(|error| io_error(&temporary, error))?;
            sinomo_core::storage::streaming_file::release_file_pages(&input, copied_offset, copied);
            sinomo_core::storage::streaming_file::release_file_pages(
                &output,
                copied_offset,
                copied,
            );
            copied_offset += copied;
        }
        output
            .sync_all()
            .map_err(|error| io_error(&temporary, error))?;
        drop(output);
        if let Err(error) = validate(&temporary) {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        fs::rename(&temporary, &destination).map_err(|error| io_error(&destination, error))?;
    }
    validate(&destination)?;
    fs::canonicalize(&destination).map_err(|error| io_error(&destination, error))
}

pub fn save_rollout_coordinator_plan(
    paths: &SelfRolloutPaths,
    plan: &RolloutCoordinatorPlan,
) -> Result<(), RolloutError> {
    plan.validate()?;
    write_object(&rollout_coordinator_plan_path(paths, &plan.id)?, plan)?;
    write_object(&paths.root.join("coordinator/latest.sobj"), &plan.id)?;
    if (plan.complete() || plan.cancelled)
        && let Err(error) = crate::prune_rollout_coordinator_artifacts(paths)
    {
        tracing::warn!(%error, "could not reclaim settled rollout artifacts");
    }
    Ok(())
}

pub fn load_rollout_coordinator_plan(
    paths: &SelfRolloutPaths,
    id: Option<&str>,
) -> Result<RolloutCoordinatorPlan, RolloutError> {
    let id = match id {
        Some(id) => id.to_string(),
        None => read_object(&paths.root.join("coordinator/latest.sobj"))?,
    };
    let plan: RolloutCoordinatorPlan = read_object(&rollout_coordinator_plan_path(paths, &id)?)?;
    plan.validate()?;
    if plan.id != id {
        return Err(RolloutError::InvalidArtifact {
            detail: "coordinator plan identity mismatch".into(),
        });
    }
    Ok(plan)
}

pub fn unfinished_rollout_coordinator_plan_ids(
    paths: &SelfRolloutPaths,
) -> Result<Vec<String>, RolloutError> {
    Ok(rollout_coordinator_plans(paths)?
        .into_iter()
        .filter(|plan| !plan.complete() && !plan.cancelled)
        .map(|plan| plan.id)
        .collect())
}

pub fn rollout_coordinator_plans(
    paths: &SelfRolloutPaths,
) -> Result<Vec<RolloutCoordinatorPlan>, RolloutError> {
    let directory = paths.root.join("coordinator");
    let mut ids = Vec::new();
    let entries = match fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(ids),
        Err(error) => return Err(io_error(&directory, error)),
    };
    for entry in entries {
        let path = entry.map_err(|error| io_error(&directory, error))?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "sobj")
            && path.file_name().is_some_and(|name| name != "latest.sobj")
        {
            let id = path.file_stem().and_then(|id| id.to_str()).ok_or_else(|| {
                RolloutError::InvalidArtifact {
                    detail: "invalid coordinator plan filename".into(),
                }
            })?;
            let plan = load_rollout_coordinator_plan(paths, Some(id))?;
            ids.push(plan);
        }
    }
    ids.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(ids)
}

/// Subscribe before reading the journal, so a newly deferred request can arm
/// reconnect recovery even if no routing generation changes.
pub fn watch_rollout_coordinator(
    paths: &SelfRolloutPaths,
) -> Result<(notify::RecommendedWatcher, tokio::sync::mpsc::Receiver<()>), RolloutError> {
    use notify::Watcher;
    let dir = paths.root.join("coordinator");
    fs::create_dir_all(&dir).map_err(|e| io_error(&dir, e))?;
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let mut watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
        if event.is_err()
            || event.is_ok_and(|e| {
                !matches!(e.kind, notify::EventKind::Access(_))
                    && e.paths
                        .iter()
                        .any(|p| p.extension().is_some_and(|ext| ext == "sobj"))
            })
        {
            let _ = tx.try_send(());
        }
    })
    .map_err(|e| io_error(&dir, std::io::Error::other(e)))?;
    watcher
        .watch(&dir, notify::RecursiveMode::NonRecursive)
        .map_err(|e| io_error(&dir, std::io::Error::other(e)))?;
    Ok((watcher, rx))
}

/// Held by every activating coordinator, including resume. A second CLI may
/// inspect state but cannot race a live coordinator's target sequence.
pub fn lock_rollout_coordinator(paths: &SelfRolloutPaths) -> Result<fs::File, RolloutError> {
    acquire_rollout_coordinator(paths, false)
}

pub fn acquire_rollout_coordinator(
    paths: &SelfRolloutPaths,
    wait: bool,
) -> Result<fs::File, RolloutError> {
    let dir = paths.root.join("coordinator");
    fs::create_dir_all(&dir).map_err(|error| io_error(&dir, error))?;
    let path = dir.join("coordinator.lock");
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|error| io_error(&path, error))?;
    (if wait {
        fs2::FileExt::lock_exclusive(&file)
    } else {
        fs2::FileExt::try_lock_exclusive(&file)
    })
    .map_err(|error| RolloutError::Io {
        path: path.display().to_string(),
        detail: format!("another rollout coordinator is active: {error}"),
    })?;
    Ok(file)
}

fn io_error(path: &Path, error: std::io::Error) -> RolloutError {
    RolloutError::Io {
        path: path.display().to_string(),
        detail: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coordinator_capture_rejects_changed_source_and_corrupt_retained_copy() {
        let root = sinomo_testdir::TestDir::new("rollout-coordinator-capture-integrity");
        let paths = SelfRolloutPaths::new(&root);
        let source = root.join("candidate");
        let original = b"original immutable bytes";
        fs::write(&source, original).unwrap();
        let spec = crate::ClusterRolloutUploadArtifactSpec {
            artifact_id: "binary".into(),
            total_bytes: original.len() as u64,
            blake3: blake3::hash(original).as_bytes().to_vec(),
        };
        // A same-length input mutation after preparation must never publish a
        // digest-addressed replay copy or leave an abandoned partial capture.
        fs::write(&source, vec![b'x'; original.len()]).unwrap();
        assert!(matches!(
            cache_rollout_coordinator_artifact(&paths, &source, &spec),
            Err(RolloutError::InvalidArtifact { .. })
        ));
        assert_eq!(
            fs::read_dir(paths.root.join("coordinator/artifacts"))
                .unwrap()
                .count(),
            0
        );

        fs::write(&source, original).unwrap();
        let retained = cache_rollout_coordinator_artifact(&paths, &source, &spec).unwrap();
        fs::write(&source, b"a later operator build").unwrap();
        assert_eq!(fs::read(&retained).unwrap(), original);
        fs::write(&retained, vec![b'y'; original.len()]).unwrap();
        assert!(matches!(
            cache_rollout_coordinator_artifact(&paths, &source, &spec),
            Err(RolloutError::InvalidArtifact { .. })
        ));
        assert_eq!(fs::read(&retained).unwrap(), vec![b'y'; original.len()]);
    }

    #[test]
    fn coordinator_checkpoint_survives_interrupt_with_original_operation_identity() {
        let root = sinomo_testdir::TestDir::new("rollout-coordinator-checkpoint");
        let paths = SelfRolloutPaths::new(&root);
        let binary = root.join("candidate");
        fs::write(&binary, b"candidate").unwrap();
        let manifest = crate::prepare_cluster_rollout_binary_manifest_for_target(
            "source",
            &binary,
            &[],
            "linux",
            "x86_64",
            "0.0.0.0",
            24500,
            24501,
            "request-a",
        )
        .unwrap();
        let original_upload_id = manifest.upload_id.clone();
        let retained =
            cache_rollout_coordinator_artifact(&paths, &binary, &manifest.binary).unwrap();
        fs::write(&binary, b"rebuilt output").unwrap();
        assert_eq!(fs::read(&retained).unwrap(), b"candidate");
        let mut plan = RolloutCoordinatorPlan {
            schema_version: 1,
            selection: None,
            cancelled: false,
            id: Id::generate().to_string(),
            cluster_id: Id::generate(),
            source_repo: root.to_path_buf(),
            source_revision: None,
            targets: vec![RolloutCoordinatorTarget {
                node_id: Id::generate(),
                address: "node:24500".into(),
                endpoint: None,
                restart_endpoints: vec![],
                was_voter: true,
                platform: None,
                artifacts: vec![RolloutArtifactSource {
                    artifact_id: manifest.binary.artifact_id.clone(),
                    path: retained,
                }],
                manifest,
                submitted: true,
                verified: false,
            }],
        };
        let lock = lock_rollout_coordinator(&paths).unwrap();
        assert!(lock_rollout_coordinator(&paths).is_err());
        save_rollout_coordinator_plan(&paths, &plan).unwrap();
        drop(lock);
        let _resumed_lock = lock_rollout_coordinator(&paths).unwrap();
        let recovered = load_rollout_coordinator_plan(&paths, None).unwrap();
        assert!(recovered.targets[0].submitted);
        assert!(!recovered.complete());
        assert_eq!(recovered.targets[0].manifest.upload_id, original_upload_id);
        assert_eq!(recovered.targets[0].manifest.port, 24500);
        plan.targets[0].verified = true;
        save_rollout_coordinator_plan(&paths, &plan).unwrap();
        assert!(
            load_rollout_coordinator_plan(&paths, Some(&plan.id))
                .unwrap()
                .complete()
        );
        assert!(load_rollout_coordinator_plan(&paths, Some("../escape")).is_err());
        let mut later = plan.clone();
        later.id = Id::generate().to_string();
        later.targets[0].verified = false;
        save_rollout_coordinator_plan(&paths, &later).unwrap();
        plan.cancelled = true;
        save_rollout_coordinator_plan(&paths, &plan).unwrap();
        assert_eq!(
            unfinished_rollout_coordinator_plan_ids(&paths).unwrap(),
            vec![later.id],
            "retiring an older plan must not hide another unfinished plan behind the latest pointer"
        );
    }
}

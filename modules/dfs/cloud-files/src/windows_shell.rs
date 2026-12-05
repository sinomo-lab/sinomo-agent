//! Reactive File Explorer status projection for the Windows provider.
//!
//! Explorer reads properties stored by Windows. No Sinomo COM server is loaded
//! into Explorer, and no shell query can enter DFS, the network, or the queue.
//! The provider pushes a bounded update only when an already-durable local
//! writeback state changes.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::registration_journal::RegistrationJournal;
use std::os::windows::io::{FromRawHandle, OwnedHandle};
use windows::Storage::Provider::{
    StorageProviderHydrationPolicy, StorageProviderHydrationPolicyModifier,
    StorageProviderInSyncPolicy, StorageProviderItemProperties, StorageProviderItemProperty,
    StorageProviderItemPropertyDefinition, StorageProviderPopulationPolicy,
    StorageProviderSyncRootInfo, StorageProviderSyncRootManager,
};
use windows::Storage::Streams::{DataReader, DataWriter};
use windows::Storage::{IStorageItem, StorageFile, StorageFolder};
use windows::Win32::Foundation::{HLOCAL, LocalFree, RPC_E_CHANGED_MODE};
use windows::Win32::Security::Authorization::ConvertSidToStringSidW;
use windows::Win32::Security::{GetTokenInformation, TOKEN_QUERY, TOKEN_USER, TokenUser};
use windows::Win32::System::Com::{COINIT_MULTITHREADED, CoInitializeEx, CoUninitialize};
use windows::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
use windows::core::{HSTRING, Interface};
use windows_collections::IIterable;

use crate::sync_executor::CloudFilesDfsMutationCommand;
use crate::windows_sync::{CloudFilesExplorerItemStatus, CloudFilesWritableSyncState};

const MAX_TAG_INDEX_BYTES: usize = 4 * 1024 * 1024;
fn status_icon(status: CloudFilesExplorerItemStatus) -> Result<String, String> {
    use windows::Win32::UI::Shell::{
        SHGSI_ICONLOCATION, SHGetStockIconInfo, SHSTOCKICONINFO, SIID_ERROR, SIID_INFO, SIID_SHARE,
        SIID_SLOWFILE, SIID_WARNING,
    };
    let stock = match status {
        CloudFilesExplorerItemStatus::WaitingToUpload => SIID_INFO,
        CloudFilesExplorerItemStatus::Uploading => SIID_SHARE,
        CloudFilesExplorerItemStatus::Retrying => SIID_SLOWFILE,
        CloudFilesExplorerItemStatus::Conflict => SIID_WARNING,
        CloudFilesExplorerItemStatus::Failed => SIID_ERROR,
    };
    let mut icon = SHSTOCKICONINFO {
        cbSize: size_of::<SHSTOCKICONINFO>() as u32,
        ..Default::default()
    };
    unsafe { SHGetStockIconInfo(stock, SHGSI_ICONLOCATION, &mut icon) }
        .map_err(|e| shell_error("resolve status icon", e))?;
    let path = icon.szPath;
    let length = path.iter().position(|c| *c == 0).unwrap_or(path.len());
    let index = icon.iIcon;
    Ok(format!(
        "{},{index}",
        String::from_utf16_lossy(&path[..length])
    ))
}

const STATUS_DEFINITIONS: &[(CloudFilesExplorerItemStatus, i32, &str)] = &[
    (
        CloudFilesExplorerItemStatus::WaitingToUpload,
        1,
        "Waiting to upload",
    ),
    (CloudFilesExplorerItemStatus::Uploading, 2, "Uploading"),
    (CloudFilesExplorerItemStatus::Retrying, 3, "Retrying"),
    (CloudFilesExplorerItemStatus::Conflict, 4, "Conflict"),
    (CloudFilesExplorerItemStatus::Failed, 5, "Sync failed"),
];

fn shell_error(operation: &str, error: impl std::fmt::Display) -> String {
    format!("{operation}: {error}")
}

struct ComApartment(bool);

impl ComApartment {
    fn enter_mta() -> Result<Self, windows::core::HRESULT> {
        let status = unsafe { CoInitializeEx(None, COINIT_MULTITHREADED) };
        if status.is_ok() {
            Ok(Self(true))
        } else {
            Err(status)
        }
    }
}

impl Drop for ComApartment {
    fn drop(&mut self) {
        if self.0 {
            unsafe { CoUninitialize() };
        }
    }
}

fn run_in_mta<T, F>(operation: &'static str, task: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, String> + Send + 'static,
{
    match ComApartment::enter_mta() {
        Ok(_apartment) => task(),
        Err(status) if status == RPC_E_CHANGED_MODE => thread::Builder::new()
            .name("sinomo-cloud-files-shell".to_string())
            .spawn(move || {
                let _apartment =
                    ComApartment::enter_mta().map_err(|status| shell_error(operation, status))?;
                task()
            })
            .map_err(|error| shell_error("spawn Cloud Files shell operation", error))?
            .join()
            .map_err(|_| format!("{operation}: shell worker panicked"))?,
        Err(status) => Err(shell_error(operation, status)),
    }
}

fn definition_tuple(
    definition: &StorageProviderItemPropertyDefinition,
) -> Result<(i32, String), String> {
    Ok((
        definition
            .Id()
            .map_err(|error| shell_error("read custom-state ID", error))?,
        definition
            .DisplayNameResource()
            .map_err(|error| shell_error("read custom-state label", error))?
            .to_string(),
    ))
}

fn shell_root_id(journal: &RegistrationJournal) -> windows::core::Result<String> {
    use windows::core::PWSTR;
    let mut token = Default::default();
    unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token)? };
    let _token = unsafe { OwnedHandle::from_raw_handle(token.0) };
    let mut size = 0;
    let result = unsafe { GetTokenInformation(token, TokenUser, None, 0, &mut size) };
    if size == 0 {
        result?;
        return Err(windows::core::Error::from(
            windows::Win32::Foundation::E_UNEXPECTED,
        ));
    }
    let mut words = vec![0usize; (size as usize).div_ceil(size_of::<usize>())];
    unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            Some(words.as_mut_ptr().cast()),
            size,
            &mut size,
        )?
    };
    let user = unsafe { &*words.as_ptr().cast::<TOKEN_USER>() };
    let mut sid = PWSTR::null();
    unsafe { ConvertSidToStringSidW(user.User.Sid, &mut sid)? };
    let name = unsafe { sid.to_string() };
    unsafe {
        let _ = LocalFree(Some(HLOCAL(sid.0.cast())));
    }
    Ok(format!(
        "{}!{}!{}",
        journal.provider_name, name?, journal.registration_nonce
    ))
}

fn owned_shell_root(
    journal: &RegistrationJournal,
    folder: &StorageFolder,
    id: &str,
) -> Result<Option<StorageProviderSyncRootInfo>, String> {
    let info = match StorageProviderSyncRootManager::GetSyncRootInformationForFolder(folder) {
        Ok(info) => Some(info),
        Err(e)
            if e.code()
                == windows::core::HRESULT::from_win32(
                    windows::Win32::Foundation::ERROR_NOT_FOUND.0,
                ) =>
        {
            // Register is an upsert by ID. A missing folder mapping alone does
            // not authorize replacing a different folder with the same ID.
            let roots = StorageProviderSyncRootManager::GetCurrentSyncRoots()
                .map_err(|e| shell_error("list Explorer roots", e))?;
            let mut by_id = None;
            for entry in roots {
                if entry
                    .Id()
                    .map_err(|e| shell_error("read Explorer root ID", e))?
                    .to_string()
                    .eq_ignore_ascii_case(id)
                {
                    by_id = Some(entry);
                    break;
                }
            }
            by_id
        }
        Err(e) => return Err(shell_error("read Explorer root", e)),
    };
    let Some(info) = info else { return Ok(None) };
    let observed = info
        .Id()
        .map_err(|e| shell_error("read Explorer root ID", e))?;
    let path = info
        .Path()
        .and_then(|p| p.Path())
        .map_err(|e| shell_error("read Explorer root path", e))?;
    if observed != id
        || fs::canonicalize(Path::new(&path.to_string()))
            .map_err(|e| shell_error("resolve Explorer root path", e))?
            != fs::canonicalize(&journal.sync_root)
                .map_err(|e| shell_error("resolve owned root", e))?
    {
        return Err("Explorer mapping belongs to a different provider or folder".into());
    }
    let reader = info
        .Context()
        .and_then(|c| DataReader::FromBuffer(&c))
        .map_err(|e| shell_error("read Explorer registration identity", e))?;
    if reader
        .UnconsumedBufferLength()
        .map_err(|e| shell_error("read Explorer identity size", e))? as usize
        != journal.root_identity.len()
    {
        return Err(
            "Explorer registration identity length differs from the registration journal".into(),
        );
    }
    let mut bytes = vec![0; journal.root_identity.len()];
    reader
        .ReadBytes(&mut bytes)
        .map_err(|e| shell_error("read Explorer identity", e))?;
    if bytes != journal.root_identity {
        return Err("Explorer registration identity differs from the registration journal".into());
    }
    Ok(Some(info))
}

fn shell_folder(root: &Path) -> Result<StorageFolder, String> {
    StorageFolder::GetFolderFromPathAsync(&HSTRING::from(root.as_os_str()))
        .and_then(|task| task.join())
        .map_err(|e| shell_error("open owned root for Explorer", e))
}

fn configure_sync_root_status_schema_inner(
    journal: &RegistrationJournal,
    icon: &str,
) -> Result<bool, String> {
    if !StorageProviderSyncRootManager::IsSupported()
        .map_err(|e| shell_error("query Explorer support", e))?
    {
        return Err("Windows storage-provider custom properties are unavailable".into());
    }
    let folder = shell_folder(&journal.sync_root)?;
    let id = shell_root_id(journal).map_err(|e| shell_error("identify current Windows user", e))?;
    let existing = owned_shell_root(journal, &folder, &id)?;
    let is_new = existing.is_none();
    let info = match existing {
        Some(info) => info,
        None => StorageProviderSyncRootInfo::new()
            .map_err(|e| shell_error("create Explorer registration", e))?,
    };
    let definitions = info
        .StorageProviderItemPropertyDefinitions()
        .map_err(|error| shell_error("read Cloud Files custom-state definitions", error))?;
    let mut observed = Vec::new();
    for index in 0..definitions
        .Size()
        .map_err(|error| shell_error("count Cloud Files custom-state definitions", error))?
    {
        let definition = definitions
            .GetAt(index)
            .map_err(|error| shell_error("read Cloud Files custom-state definition", error))?;
        observed.push(definition_tuple(&definition)?);
    }
    let expected = STATUS_DEFINITIONS
        .iter()
        .map(|(_, id, label)| (*id, (*label).to_string()))
        .collect::<Vec<_>>();
    if !is_new
        && observed == expected
        && info.DisplayNameResource().is_ok_and(|n| n == "Sinomo")
        && info.IconResource().is_ok_and(|r| r == icon)
        && info
            .Version()
            .is_ok_and(|v| v == journal.provider_version.as_str())
    {
        return Ok(false);
    }
    (|| -> windows::core::Result<()> {
        info.SetId(&HSTRING::from(&id))?;
        info.SetPath(&folder)?;
        info.SetDisplayNameResource(&HSTRING::from("Sinomo"))?;
        info.SetIconResource(&HSTRING::from(icon))?;
        info.SetVersion(&HSTRING::from(&journal.provider_version))?;
        info.SetProviderId(crate::windows_impl::CLOUD_FILES_PROVIDER_ID)?;
        info.SetHydrationPolicy(StorageProviderHydrationPolicy::Progressive)?;
        info.SetHydrationPolicyModifier(
            StorageProviderHydrationPolicyModifier::AutoDehydrationAllowed,
        )?;
        // WinRT exposes no Partial population policy. The caller restores the
        // native CFAPI policies under the root lease before connecting.
        info.SetPopulationPolicy(StorageProviderPopulationPolicy::Full)?;
        info.SetInSyncPolicy(
            StorageProviderInSyncPolicy::FileCreationTime
                | StorageProviderInSyncPolicy::FileReadOnlyAttribute
                | StorageProviderInSyncPolicy::FileHiddenAttribute
                | StorageProviderInSyncPolicy::FileSystemAttribute
                | StorageProviderInSyncPolicy::FileLastWriteTime
                | StorageProviderInSyncPolicy::DirectoryCreationTime
                | StorageProviderInSyncPolicy::DirectoryReadOnlyAttribute
                | StorageProviderInSyncPolicy::DirectoryHiddenAttribute
                | StorageProviderInSyncPolicy::DirectorySystemAttribute
                | StorageProviderInSyncPolicy::DirectoryLastWriteTime,
        )?;
        let writer = DataWriter::new()?;
        writer.WriteBytes(&journal.root_identity)?;
        info.SetContext(&writer.DetachBuffer()?)
    })()
    .map_err(|e| shell_error("configure Explorer registration", e))?;
    definitions
        .Clear()
        .map_err(|error| shell_error("replace Cloud Files custom-state definitions", error))?;
    for (_, id, label) in STATUS_DEFINITIONS {
        let definition = StorageProviderItemPropertyDefinition::new()
            .map_err(|error| shell_error("create Cloud Files custom-state definition", error))?;
        definition
            .SetId(*id)
            .map_err(|error| shell_error("set Cloud Files custom-state ID", error))?;
        definition
            .SetDisplayNameResource(&HSTRING::from(*label))
            .map_err(|error| shell_error("set Cloud Files custom-state label", error))?;
        definitions
            .Append(&definition)
            .map_err(|error| shell_error("append Cloud Files custom-state definition", error))?;
    }
    StorageProviderSyncRootManager::Register(&info)
        .map_err(|error| shell_error("register Cloud Files Explorer status schema", error))?;
    owned_shell_root(journal, &folder, &id)?
        .ok_or_else(|| "Explorer did not retain the registered root".to_owned())?;
    Ok(true)
}

/// Add the provider-specific status vocabulary to an already-owned sync root.
/// The core mount remains usable if the shell extension surface is unavailable.
pub(crate) fn configure_sync_root_status_schema(
    journal: &RegistrationJournal,
    app: &Path,
) -> Result<bool, String> {
    let journal = journal.clone();
    let icon = if app.is_file() {
        format!(
            "{},0",
            app.display().to_string().trim_start_matches(r"\\?\")
        )
    } else {
        "%SystemRoot%\\System32\\imageres.dll,-4".into()
    };
    run_in_mta("configure Explorer root", move || {
        configure_sync_root_status_schema_inner(&journal, &icon)
    })
}

/// WinRT also unregisters the underlying CFAPI root. Invoke only after the
/// native ownership proof and the user's explicit relinquish decision.
pub(crate) fn unregister_owned_shell_root(journal: &RegistrationJournal) -> Result<bool, String> {
    let journal = journal.clone();
    run_in_mta("remove Explorer registration", move || {
        let folder = shell_folder(&journal.sync_root)?;
        let id =
            shell_root_id(&journal).map_err(|e| shell_error("identify current Windows user", e))?;
        if owned_shell_root(&journal, &folder, &id)?.is_some() {
            StorageProviderSyncRootManager::Unregister(&HSTRING::from(id))
                .map_err(|e| shell_error("unregister owned Explorer root", e))?;
            return Ok(true);
        }
        Ok(false)
    })
}

fn status_definition(status: CloudFilesExplorerItemStatus) -> (i32, &'static str) {
    STATUS_DEFINITIONS
        .iter()
        .find_map(|(candidate, id, label)| (*candidate == status).then_some((*id, *label)))
        .expect("every Explorer status has a registered definition")
}

fn storage_item(path: &Path, is_directory: bool) -> Result<IStorageItem, String> {
    let path = HSTRING::from(path.as_os_str().to_string_lossy().as_ref());
    if is_directory {
        StorageFolder::GetFolderFromPathAsync(&path)
            .map_err(|error| shell_error("open Explorer status directory", error))?
            .join()
            .map_err(|error| shell_error("resolve Explorer status directory", error))?
            .cast::<IStorageItem>()
            .map_err(|error| shell_error("cast Explorer status directory", error))
    } else {
        StorageFile::GetFileFromPathAsync(&path)
            .map_err(|error| shell_error("open Explorer status file", error))?
            .join()
            .map_err(|error| shell_error("resolve Explorer status file", error))?
            .cast::<IStorageItem>()
            .map_err(|error| shell_error("cast Explorer status file", error))
    }
}

fn set_item_status(
    root: &Path,
    resolved_root: &Path,
    path: &Path,
    status: Option<CloudFilesExplorerItemStatus>,
) -> Result<(), String> {
    let Some(is_directory) = crate::windows_impl::physical_item_is_directory(root, path)? else {
        return if status.is_none() {
            Ok(())
        } else {
            Err("Explorer item is absent from disk".into())
        };
    };
    let actual = fs::canonicalize(path).map_err(|e| shell_error("resolve Explorer item", e))?;
    if !actual.starts_with(resolved_root) {
        return Err(format!(
            "Explorer item {} resolves outside the sync root",
            path.display()
        ));
    }
    let item = storage_item(path, is_directory)?;
    let mut properties = Vec::new();
    if let Some(status) = status {
        let (id, label) = status_definition(status);
        let property = StorageProviderItemProperty::new()
            .map_err(|error| shell_error("create Explorer item status", error))?;
        property
            .SetId(id)
            .map_err(|error| shell_error("set Explorer item status ID", error))?;
        property
            .SetValue(&HSTRING::from(label))
            .map_err(|error| shell_error("set Explorer item status text", error))?;
        property
            .SetIconResource(&HSTRING::from(status_icon(status)?))
            .map_err(|error| shell_error("set Explorer item status icon", error))?;
        properties.push(property);
    }
    let properties: IIterable<StorageProviderItemProperty> =
        properties.into_iter().map(Some).collect::<Vec<_>>().into();
    StorageProviderItemProperties::SetAsync(&item, &properties)
        .map_err(|error| shell_error("start Explorer item status update", error))?
        .join()
        .map_err(|error| shell_error("complete Explorer item status update", error))
}

fn sifs_to_local(sync_root: &Path, root_path: &str, path: &str) -> Result<PathBuf, String> {
    fn canonical(path: &str) -> Result<Vec<&str>, String> {
        if !path.starts_with('/')
            || path.contains(['\\', ':', '*', '?', '\0'])
            || (path != "/"
                && path[1..]
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == ".."))
        {
            return Err(format!("SIFS path `{path}` is not canonical"));
        }
        let mut result = Vec::new();
        for component in Path::new(path).components() {
            match component {
                Component::RootDir => {}
                Component::Normal(name) => result.push(
                    name.to_str()
                        .ok_or_else(|| format!("SIFS path `{path}` is not UTF-8"))?,
                ),
                _ => return Err(format!("SIFS path `{path}` is not canonical")),
            }
        }
        Ok(result)
    }
    let root = canonical(root_path)?;
    let path = canonical(path)?;
    if !path.starts_with(&root) {
        return Err(format!(
            "SIFS path `{path:?}` is outside mounted root `{root_path}`"
        ));
    }
    let mut local = sync_root.to_path_buf();
    for component in &path[root.len()..] {
        local.push(component);
    }
    Ok(local)
}

fn mutation_status_path(command: &CloudFilesDfsMutationCommand) -> String {
    use crate::local_change_queue::CloudFilesLocalOperationKind;

    match command.kind {
        CloudFilesLocalOperationKind::DeleteFile
        | CloudFilesLocalOperationKind::DeleteDirectory => command
            .source_path
            .trim_end_matches('/')
            .rsplit_once('/')
            .map_or_else(
                || "/".to_string(),
                |(parent, _)| {
                    if parent.is_empty() {
                        "/".to_string()
                    } else {
                        parent.to_string()
                    }
                },
            ),
        CloudFilesLocalOperationKind::Rename => command
            .destination_path
            .clone()
            .unwrap_or_else(|| command.source_path.clone()),
        _ => command.source_path.clone(),
    }
}

// The cache carries no DFS authority. Keep its file and directory in the
// module-owned location even if an old installation left a reparse point.
fn check_tag_index(path: &Path) -> Result<(), String> {
    use std::os::windows::fs::MetadataExt;
    use windows::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
    let parent = path
        .parent()
        .ok_or_else(|| "Explorer tag index has no parent".to_owned())?;
    for (item, is_dir) in [(parent, true), (path, false)] {
        match fs::symlink_metadata(item) {
            Ok(m)
                if m.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT.0 != 0
                    || if is_dir { !m.is_dir() } else { !m.is_file() } =>
            {
                return Err(format!(
                    "unexpected Explorer tag index entry {}",
                    item.display()
                ));
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(shell_error("inspect Explorer tag index", e)),
        }
    }
    Ok(())
}

/// Shared, mount-scoped cache. Equality suppresses every unchanged update, so
/// an idle provider performs no shell calls and no disk I/O for decoration.
pub(crate) struct CloudFilesExplorerStatusProjector {
    sync_root: PathBuf,
    root_path: String,
    cache_file: Option<PathBuf>,
    // Persist only names on which we may have set a custom property. DFS
    // queue and reconciliation records remain the source of every label.
    tagged: BTreeSet<String>,
    retry_at: Option<Instant>,
    retry_count: u32,
    warning: Option<String>,
    desired: BTreeMap<String, CloudFilesExplorerItemStatus>,
    published: BTreeMap<String, CloudFilesExplorerItemStatus>,
}

impl CloudFilesExplorerStatusProjector {
    pub(crate) fn new(sync_root: PathBuf, root_path: String) -> Self {
        Self {
            sync_root,
            root_path,
            cache_file: None,
            tagged: BTreeSet::new(),
            retry_at: None,
            retry_count: 0,
            warning: None,
            desired: BTreeMap::new(),
            published: BTreeMap::new(),
        }
    }

    pub(crate) fn observe_state(&mut self, state: &CloudFilesWritableSyncState) {
        self.set_desired(state.explorer_item_statuses());
    }

    pub(super) fn set_desired(&mut self, desired: BTreeMap<String, CloudFilesExplorerItemStatus>) {
        if self.desired != desired {
            self.desired = desired;
            self.retry_at = None;
            self.retry_count = 0;
        }
        self.reconcile();
    }

    pub(crate) fn observe_uploading(&mut self, command: &CloudFilesDfsMutationCommand) {
        let path = mutation_status_path(command);
        self.desired
            .entry(path)
            .and_modify(|status| *status = (*status).max(CloudFilesExplorerItemStatus::Uploading))
            .or_insert(CloudFilesExplorerItemStatus::Uploading);
        self.reconcile();
    }

    pub(super) fn enable(&mut self, cache_file: Result<PathBuf, String>) {
        match cache_file.and_then(|path| {
            check_tag_index(&path)?;
            let tagged = match fs::File::open(&path) {
                Ok(file) => {
                    let mut bytes = Vec::new();
                    file.take(MAX_TAG_INDEX_BYTES as u64 + 1)
                        .read_to_end(&mut bytes)
                        .map_err(|e| shell_error("read Explorer tag index", e))?;
                    if bytes.len() > MAX_TAG_INDEX_BYTES {
                        return Err("Explorer tag index exceeds its size limit".into());
                    }
                    let paths: BTreeSet<String> = sinomo_module_api::decode_sobj(&bytes)
                        .map_err(|e| shell_error("decode Explorer tag index", e))?;
                    for name in &paths {
                        sifs_to_local(&self.sync_root, &self.root_path, name)?;
                    }
                    paths
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeSet::new(),
                Err(e) => return Err(shell_error("open Explorer tag index", e)),
            };
            Ok((path, tagged))
        }) {
            Ok((path, tagged)) => {
                self.cache_file = Some(path);
                self.tagged = tagged;
                self.reconcile();
            }
            Err(error) => self.warning = Some(error),
        }
    }

    pub(super) fn warning(&self) -> Option<&str> {
        self.warning.as_deref()
    }
    pub(super) fn next_retry_in(&self) -> Option<Duration> {
        self.retry_at
            .map(|at| at.saturating_duration_since(Instant::now()))
    }

    fn record_tagged(&mut self, tagged: BTreeSet<String>) -> Result<(), String> {
        if self.tagged == tagged {
            return Ok(());
        }
        use sinomo_runtime::storage::durable_file::{self, DurableAtomicFileOptions};
        let index = self.cache_file.as_ref().expect("enabled Explorer index");
        check_tag_index(index)?;
        if tagged.is_empty() {
            durable_file::remove_file_if_exists_and_sync_parent(index)
                .map_err(|e| shell_error("clear Explorer tag index", e))?;
            self.tagged = tagged;
            return Ok(());
        }
        let bytes = sinomo_module_api::encode_sobj(&tagged)
            .map_err(|e| shell_error("encode Explorer tag index", e))?;
        if bytes.len() > MAX_TAG_INDEX_BYTES {
            return Err("Explorer tag index exceeds its size limit".into());
        }
        durable_file::write_file_atomic(
            index,
            &bytes,
            DurableAtomicFileOptions::new("explorer-tags", "update").sync_all(),
        )
        .map_err(|e| shell_error("persist Explorer tag index", e))?;
        self.tagged = tagged;
        Ok(())
    }

    fn reconcile(&mut self) {
        if self.cache_file.is_none() || self.retry_at.is_some_and(|at| Instant::now() < at) {
            return;
        }
        match self.publish_changes() {
            Ok(()) => {
                self.warning = None;
                self.retry_at = None;
                self.retry_count = 0;
            }
            Err(detail) => {
                if self.warning.as_ref() != Some(&detail) {
                    crate::host_log(&detail);
                }
                self.warning = Some(detail);
                self.retry_count = self.retry_count.saturating_add(1);
                self.retry_at = match self.retry_count {
                    1 => Some(Instant::now() + Duration::from_secs(1)),
                    2 => Some(Instant::now() + Duration::from_secs(4)),
                    _ => None,
                };
            }
        }
    }

    fn publish_changes(&mut self) -> Result<(), String> {
        if self.desired == self.published && self.tagged.iter().eq(self.published.keys()) {
            return Ok(());
        }
        let mut tagged = self.tagged.clone();
        let mut first_error = None;
        let mut changes = Vec::new();
        for (path, status) in &self.desired {
            if self.published.get(path) == Some(status) {
                continue;
            }
            match sifs_to_local(&self.sync_root, &self.root_path, path) {
                Ok(local) => {
                    tagged.insert(path.clone());
                    changes.push((path.clone(), local, Some(*status)));
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        for path in &self.tagged {
            if !self.desired.contains_key(path) {
                changes.push((
                    path.clone(),
                    sifs_to_local(&self.sync_root, &self.root_path, path)?,
                    None,
                ));
            }
        }
        if changes.is_empty() {
            return first_error.map_or(Ok(()), Err);
        }
        let root = self.sync_root.clone();
        let resolved_root =
            fs::canonicalize(&root).map_err(|e| shell_error("resolve Explorer sync root", e))?;
        // Record each name before its first SetAsync. If the process exits
        // after publication, restart can still clear a retired operation.
        self.record_tagged(tagged)?;
        let results = run_in_mta("publish Explorer statuses", move || {
            Ok(changes
                .into_iter()
                .map(|(path, local, status)| {
                    let result = set_item_status(&root, &resolved_root, &local, status)
                        .map_err(|e| format!("{}: {e}", local.display()));
                    (path, status, result)
                })
                .collect::<Vec<_>>())
        })?;
        let mut remaining = self.tagged.clone();
        for (path, status, result) in results {
            match (status, result) {
                (Some(status), Ok(())) => {
                    self.published.insert(path, status);
                }
                (None, Ok(())) => {
                    self.published.remove(&path);
                    remaining.remove(&path);
                }
                (_, Err(error)) => {
                    self.published.remove(&path);
                    first_error.get_or_insert(error);
                }
            }
        }
        self.record_tagged(remaining)?;
        first_error.map_or(Ok(()), Err)
    }
}

pub(crate) type SharedExplorerStatusProjector = Arc<Mutex<CloudFilesExplorerStatusProjector>>;

pub(crate) fn observe_explorer_state(
    projector: &SharedExplorerStatusProjector,
    state: &CloudFilesWritableSyncState,
) {
    match projector.lock() {
        Ok(mut projector) => projector.observe_state(state),
        Err(_) => crate::host_log("Cloud Files Explorer status projector is poisoned"),
    }
}

pub(crate) fn enable_explorer_status(
    projector: &SharedExplorerStatusProjector,
    cache_file: Result<PathBuf, String>,
) {
    match projector.lock() {
        Ok(mut projector) => projector.enable(cache_file),
        Err(_) => crate::host_log("Cloud Files Explorer status projector is poisoned"),
    }
}

pub(crate) fn observe_explorer_upload(
    projector: &SharedExplorerStatusProjector,
    command: &CloudFilesDfsMutationCommand,
) {
    match projector.lock() {
        Ok(mut projector) => projector.observe_uploading(command),
        Err(_) => crate::host_log("Cloud Files Explorer status projector is poisoned"),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub(crate) fn shell_contains_label(path: &Path, label: &str) -> bool {
        use windows::Foundation::IPropertyValue;
        let path = path.to_path_buf();
        let needle = label
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>();
        run_in_mta("read back Explorer label", move || {
            let bytes = (|| -> windows::core::Result<Vec<u8>> {
                let file =
                    StorageFile::GetFileFromPathAsync(&HSTRING::from(path.as_os_str()))?.join()?;
                let name = HSTRING::from("System.StorageProviderCustomStates");
                let names: IIterable<HSTRING> = vec![name.clone()].into();
                let props = file.Properties()?.RetrievePropertiesAsync(&names)?.join()?;
                if !props.HasKey(&name)? {
                    return Ok(Vec::new());
                }
                let value = props.Lookup(&name)?.cast::<IPropertyValue>()?;
                if value.Type()? == windows::Foundation::PropertyType::Empty {
                    return Ok(Vec::new());
                }
                let mut bytes = windows::core::Array::new();
                value.GetUInt8Array(&mut bytes)?;
                Ok(bytes.to_vec())
            })()
            .map_err(|e| shell_error("read back Explorer label", e))?;
            Ok(bytes.windows(needle.len()).any(|w| w == needle))
        })
        .unwrap()
    }

    #[test]
    fn custom_status_schema_is_bounded_and_stable() {
        assert_eq!(STATUS_DEFINITIONS.len(), 5);
        assert_eq!(
            STATUS_DEFINITIONS
                .iter()
                .map(|(_, id, _)| *id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
        assert_eq!(
            status_definition(CloudFilesExplorerItemStatus::Conflict),
            (4, "Conflict")
        );
    }

    #[test]
    fn mounted_sifs_paths_project_only_beneath_the_sync_root() {
        let sync_root = Path::new(r"D:\sinomo");
        assert_eq!(
            sifs_to_local(sync_root, "/services", "/services/users/human/image.jpg")
                .expect("project mounted SIFS path"),
            sync_root.join("users").join("human").join("image.jpg")
        );
        assert!(sifs_to_local(sync_root, "/services", "/users/human/image.jpg").is_err());
        assert!(sifs_to_local(sync_root, "/services", "/services/../secrets").is_err());
    }
}

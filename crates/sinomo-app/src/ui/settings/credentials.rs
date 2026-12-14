use super::*;
mod library;
mod sharing;
pub(super) use sharing::open_provider_sharing;
mod chat_request;
use sinomo_runtime::api::vault::records::ChatGrantRequest;
use sinomo_client::vault::recovery::RestoreDestination;
pub(super) use library::operation_name;
mod view;
pub(super) use view::section;
use library::{Library, Draft, Review, Subject};
use sinomo_runtime::api::{
    app::chat::ChatHistorySessionSummary,
    vault::{ItemSummary, ReplicaState, records::AuditEvent},
};
use sinomo_runtime::core::Id;
#[derive(Default, Copy, Clone, Eq, PartialEq)]
enum Page {
    ProviderSharing,
    RestoreReview,
    Withdrawals,
    #[default]
    Library,
    Create,
    Settings,
}
#[derive(Default, Copy, Clone, Eq, PartialEq)]
enum Detail {
    #[default]
    Access,
    Replicas,
    Activity,
    Edit,
}
#[derive(Default, Copy, Clone, Eq, PartialEq)]
enum NewKind {
    #[default]
    Login,
    Fields,
    Note,
    Secret,
}

use sinomo_runtime::api::vault::{
    Item, ItemEdit, ItemRef, OperatorCommand, OperatorReply, Recipient, SecretValue, UseGrant,
};
use std::collections::{BTreeMap, BTreeSet};
use zeroize::Zeroizing;

#[derive(Default)]
pub(super) struct CredentialForm {
    sharing_selection: BTreeMap<String, bool>,
    directories: Vec<sinomo_runtime::api::vault::withdrawal::Directory>,
    cleanup: Vec<sinomo_runtime::api::vault::withdrawal::CleanupStatus>,
    rekey_pending: bool,
    withdraw_permit: Option<Id>,
    passphrase: Zeroizing<String>,
    requires_passphrase: bool,
    restore_preview: Option<sinomo_runtime::api::vault::RestorePreview>,
    backup_path: String,
    identity_path: String,
    recovery_recipient: String,
    approved_node: String,
    username: Zeroizing<String>,
    field: String,
    library: Option<Library>,
    selected: Option<ItemRef>,
    requested_item: Option<ItemRef>,
    chat_request: Option<ChatGrantRequest>,
    chat_subject: Option<Subject>,
    chat_duration: library::DurationChoice,
    chat_field: Option<String>,
    page: Page,
    detail: Detail,
    new_kind: NewKind,
    search: String,
    pub(super) filter_version: u64,
    draft: Option<Draft>,
    review: Option<Review>,
    pending: Option<Action>,
    replicas: Option<BTreeMap<Id, ReplicaState>>,
    receipt_id: String,
    reveal_field: Option<String>,
    reveal_target: Option<(Id, bool)>,
    pub(super) reveal_until: Option<std::time::Instant>,
    activity: Option<(Vec<AuditEvent>, Vec<Id>)>,
    confirm_delete: bool,
    pub(super) revealed: Option<SecretValue>,
    value: Zeroizing<String>,
    label: String,

    recipient: String,
    candidate: Option<Id>,
    checked: Option<(Id, Recipient)>,

    endpoint: String,

    pub(super) feedback: String,
    pub(super) reset: u64,
}

#[derive(Copy, Clone)]
enum Action {
    OpenSharing,
    SaveSharing,
    SetReveal,
    Withdrawals,
    Withdraw,
    PrepareManager,
    DisableManager,
    DeviceUnlock,
    EnableDevice,
    DisableDevice,
    GenerateRecovery,
    Backup,
    PreviewRestore,
    Restore,
    List,
    Status,
    Lock,
    Unlock,
    Create,
    Rotate,
    Delete,
    Approve,
    Remove,
    ConfirmGrant,
    CheckEnrollment,
    Conversations,
    Participants,
    Rename,
    Login,
    Fields,
    Note,
    Reveal,
    Hide,
    Recent,
    Reconcile,
    SetField,
    ReplaceLogin,
}

impl CredentialForm {
    fn action(&mut self, action: Action) -> Result<OperatorCommand, String> {
        let reference = || {
            self.selected
                .clone()
                .ok_or_else(|| "Select a credential.".to_owned())
        };
        let target = || {
            serde_json::from_str::<(sinomo_runtime::core::Id, Recipient)>(self.recipient.trim())
                .map_err(|_| {
                    "Paste the public recipient details from the enrolled node.".to_string()
                })
        };
        Ok(match action {
            Action::SetField => OperatorCommand::Edit {
                reference: reference()?,
                change: ItemEdit::SetField {
                    name: self.field.clone(),
                    value: SecretValue::new(std::mem::take(&mut *self.value)),
                },
            },
            Action::ReplaceLogin => OperatorCommand::Edit {
                reference: reference()?,
                change: ItemEdit::ReplaceLogin(sinomo_runtime::api::vault::records::LoginValue {
                    username: SecretValue::new(std::mem::take(&mut *self.username)),
                    password: SecretValue::new(std::mem::take(&mut *self.value)),
                }),
            },
            Action::Hide => return Err("The private view is closed.".into()),
            Action::SetReveal => {
                let (node, allow) = self.reveal_target.clone().ok_or("Choose a holder.")?;
                OperatorCommand::SetReveal {
                    reference: reference()?,
                    node,
                    allow,
                    revision: self.item().ok_or("Reopen the library.")?.revision,
                }
            }
            Action::Reveal => match &self.reveal_field {
                Some(field) => OperatorCommand::RevealField {
                    reference: reference()?,
                    field: field.clone(),
                },
                None => OperatorCommand::Reveal {
                    reference: reference()?,
                },
            },
            Action::Reconcile => OperatorCommand::ReconcileRecord {
                reference: reference()?,
                receipt: Id::new(self.receipt_id.trim())
                    .map_err(|_| "Enter the receipt ID from the operation.")?,
            },
            Action::Recent => OperatorCommand::Recent {
                reference: reference()?,
            },
            Action::Login | Action::Fields | Action::Note => {
                use sinomo_runtime::api::vault::records::{RecordKind, LoginValue, PrivateFields};
                if self.label.trim().is_empty() || self.value.is_empty() {
                    return Err("Enter an item label and a private value.".into());
                }
                let entered = SecretValue::new(std::mem::take(&mut *self.value));
                let (record, value) = match action {
                    Action::Login => (
                        RecordKind::Login {
                            endpoint: self.endpoint.clone(),
                        },
                        SecretValue::new(
                            serde_json::to_string(&LoginValue {
                                username: SecretValue::new(std::mem::take(&mut *self.username)),
                                password: entered,
                            })
                            .map_err(|_| "Invalid login")?,
                        ),
                    ),
                    Action::Fields => {
                        if !sinomo_runtime::api::vault::records::valid_field(&self.field) {
                            return Err("Enter a valid field name.".into());
                        }
                        let fields: PrivateFields = [(self.field.clone(), entered)].into();
                        (
                            RecordKind::Fields,
                            SecretValue::new(
                                serde_json::to_string(&fields).map_err(|_| "Invalid field")?,
                            ),
                        )
                    }
                    _ => (RecordKind::Note, entered),
                };
                OperatorCommand::Create {
                    item: Item {
                        record: Some(record),
                        module_owner: None,
                        renewal: None,
                        label: self.label.clone(),
                        value,
                        grants: Default::default(),
                    },
                    recipients: Default::default(),
                }
            }
            Action::Lock => OperatorCommand::Lock,
            Action::Unlock => OperatorCommand::Unlock,
            Action::List => OperatorCommand::Library,
            Action::CheckEnrollment => OperatorCommand::CheckEnrollment {
                node: self.candidate.clone().ok_or("Choose a node.")?,
            },
            Action::Withdrawals => OperatorCommand::WithdrawalDirectory,
            Action::Withdraw => OperatorCommand::WithdrawPermit {
                reference: reference()?,
                permit: self
                    .withdraw_permit
                    .clone()
                    .ok_or("Select a grant or replica.")?,
            },
            Action::PrepareManager => {
                let (node, recipient) = self
                    .checked
                    .clone()
                    .filter(|(n, _)| Some(n) == self.candidate.as_ref())
                    .ok_or("Verify the device enrollment first.")?;
                OperatorCommand::PrepareWithdrawalDevice {
                    reference: reference()?,
                    node,
                    recipient,
                }
            }
            Action::DisableManager => OperatorCommand::DisableWithdrawalDevice {
                reference: reference()?,
            },
            Action::Status => OperatorCommand::PlacementStatus {
                reference: reference()?,
            },
            Action::Create => {
                if self.label.trim().is_empty() || self.value.is_empty() {
                    return Err("Enter an item label and a private value.".into());
                }
                OperatorCommand::Create {
                    item: Item {
                        record: None,
                        module_owner: None,
                        renewal: None,
                        label: self.label.clone(),
                        value: SecretValue::new(std::mem::take(&mut *self.value)),
                        grants: BTreeSet::new(),
                    },
                    recipients: BTreeMap::new(),
                }
            }
            Action::Delete => OperatorCommand::Delete {
                reference: reference()?,
            },
            Action::ConfirmGrant => {
                let review = self.review.as_ref().ok_or("Review the grant first.")?;
                if Some(&review.reference) != self.selected.as_ref() {
                    return Err("Select the credential again.".into());
                }
                OperatorCommand::ReviewGrant {
                    reference: review.reference.clone(),
                    revision: review.revision,
                    grant: review.grant.clone(),
                    revoke: review.revoke,
                }
            }
            _ => {
                let reference = reference()?;
                let change = match action {
                    Action::Approve => {
                        let (node, recipient) = match &self.checked {
                            Some(pair) if Some(&pair.0) == self.candidate.as_ref() => pair.clone(),
                            _ => target()?,
                        };
                        ItemEdit::Approve { node, recipient }
                    }
                    Action::Remove => ItemEdit::Remove {
                        node: Id::new(self.recipient.trim()).map_err(|_| "Select a replica.")?,
                    },
                    Action::Rename if !self.label.trim().is_empty() => {
                        ItemEdit::Rename(self.label.clone())
                    }
                    Action::Rotate if !self.value.is_empty() => {
                        ItemEdit::Rotate(SecretValue::new(std::mem::take(&mut *self.value)))
                    }
                    _ => return Err("Enter the new label or value.".into()),
                };
                OperatorCommand::Edit { reference, change }
            }
        })
    }
}

pub(super) enum Management {
    ShareProviders(Vec<(String, OperatorCommand)>),
    Command(OperatorCommand),
    Browse,
    BrowseRequest(ChatGrantRequest),
    Conversations,
    Participants(String),
    Reviewed {
        command: OperatorCommand,
        actor: Option<(String, Subject)>,
    },
    DeviceUnlock,
    EnableDevice,
    DisableDevice,
    GenerateRecovery(std::path::PathBuf),
    Backup {
        path: std::path::PathBuf,
        recipient: String,
        refs: Vec<ItemRef>,
    },
    Restore {
        review: Option<[u8; 32]>,
        path: std::path::PathBuf,
        identity: std::path::PathBuf,
        destination: RestoreDestination,
    },
}
impl Management {
    pub(super) fn execute(self, data: &SinomoDataDir, pass: SecretValue) -> Result<Output, String> {
        use sinomo_runtime::api::{DaemonApiClient, DaemonPaths};
        let history = || {
            let daemon = DaemonApiClient::connect_for_paths(&DaemonPaths::new(data))
                .map_err(|_| "Local conversation service unavailable.")?;
            Ok::<_, String>(sinomo_client::ChatHistoryClient::at_address(
                daemon.address(),
            ))
        };
        let command = match self {
            Self::ShareProviders(changes) => return Ok(sharing::save(data, pass, changes)),
            Self::BrowseRequest(request) => {
                let lib = Library::load(data, pass)?;
                let subject = chat_request::request_subject(
                    &request,
                    &lib,
                    history()?
                        .channel(request.conversation.as_str())
                        .map_err(|_| "Cannot verify the conversation.")?
                        .ok_or("Conversation unavailable.")?,
                )?;
                return Ok(Output::RequestedLibrary(lib, subject));
            }
            Self::Browse => return Library::load(data, pass).map(Output::Library),
            Self::Conversations => {
                return history()?
                    .list()
                    .map(Output::Conversations)
                    .map_err(|_| "Could not read the conversation catalog.".into());
            }
            Self::Participants(id) => {
                let c = history()?
                    .channel(&id)
                    .map_err(|_| "Could not load conversation participants.")?
                    .filter(|c| c.id == id)
                    .ok_or("Conversation is unavailable.")?;
                return Ok(Output::Participants(Subject::from_channel(c)));
            }
            Self::Reviewed { command, actor } => {
                if let Some((id, expected)) = actor {
                    let c = history()?
                        .channel(&id)
                        .map_err(|_| "Cannot verify the reviewed agent session.")?
                        .filter(|c| c.id == id)
                        .ok_or("Conversation no longer available.")?;
                    if !Subject::from_channel(c).contains(&expected) {
                        return Err("The workload changed. Review a current participant.".into());
                    }
                }
                Self::Command(command)
            }
            other => other,
        };
        let refresh = matches!(
            &command,
            Self::Command(
                OperatorCommand::Create { .. }
                    | OperatorCommand::Delete { .. }
                    | OperatorCommand::Edit { .. }
                    | OperatorCommand::SetReveal { .. }
                    | OperatorCommand::ReviewGrant { .. }
            ) | Self::Restore {
                review: Some(_),
                ..
            }
        );
        let auth = refresh.then(|| SecretValue::new(pass.expose_secret().to_owned()));
        let reply = command.run(data, pass)?;
        Ok(Output::Managed {
            reply,
            refreshed: auth.map(|p| Library::load(data, p)),
        })
    }
    fn run(self, data: &SinomoDataDir, passphrase: SecretValue) -> Result<OperatorReply, String> {
        use sinomo_client::vault::{self, platform, recovery};
        match self {
            Self::ShareProviders(_)
            | Self::Browse
            | Self::BrowseRequest(_)
            | Self::Conversations
            | Self::Participants(_)
            | Self::Reviewed { .. } => {
                unreachable!()
            }
            Self::Command(c) => vault::manage(data, passphrase, c),
            Self::DeviceUnlock => platform::unlock(data),
            Self::EnableDevice => platform::configure(data, passphrase, None, false),
            Self::DisableDevice => platform::disable(data, passphrase),
            Self::GenerateRecovery(path) => Ok(OperatorReply {
                recovery_recipient: Some(recovery::create_recovery_identity(data, &path)?),
                ..Default::default()
            }),
            Self::Backup {
                path,
                recipient,
                refs,
            } => recovery::backup(data, passphrase, &path, recipient, refs),
            Self::Restore {
                path,
                identity,
                destination,
                review,
            } => {
                let key = recovery::read_identity(data, &identity)?;
                match review {
                    Some(review) => {
                        recovery::confirm_restore(data, passphrase, &path, key, destination, review)
                    }
                    None => Ok(OperatorReply {
                        restore_preview: Some(recovery::preview_restore(
                            data,
                            passphrase,
                            &path,
                            key,
                            destination,
                        )?),
                        ..Default::default()
                    }),
                }
            }
        }
    }
}
fn management(form: &mut CredentialForm, action: Action) -> Result<Management, String> {
    Ok(match action {
        Action::OpenSharing => Management::Browse,
        Action::SaveSharing => Management::ShareProviders(sharing::changes(form)?),
        Action::List => form
            .chat_request
            .clone()
            .map_or(Management::Browse, Management::BrowseRequest),
        Action::ConfirmGrant => Management::Reviewed {
            command: form.action(action)?,
            actor: form.review.as_ref().and_then(|r| r.actor.clone()),
        },
        Action::Conversations => Management::Conversations,
        Action::Participants => Management::Participants(
            form.draft
                .as_ref()
                .and_then(|d| d.conversation.clone())
                .ok_or("Choose a conversation.")?,
        ),
        Action::DeviceUnlock => Management::DeviceUnlock,
        Action::EnableDevice => Management::EnableDevice,
        Action::DisableDevice => Management::DisableDevice,
        Action::GenerateRecovery => Management::GenerateRecovery(form.identity_path.trim().into()),
        Action::Backup => Management::Backup {
            path: form.backup_path.trim().into(),
            recipient: form.recovery_recipient.trim().into(),
            refs: form.selected.iter().cloned().collect(),
        },
        Action::Restore | Action::PreviewRestore => Management::Restore {
            review: if matches!(action, Action::Restore) {
                let preview = form
                    .restore_preview
                    .as_ref()
                    .filter(|p| {
                        form.page == Page::RestoreReview
                            && p.items.iter().any(|i| !i.already_restored)
                    })
                    .ok_or("Preview the archive before approving a restore.")?;
                Some(preview.review)
            } else {
                None
            },
            path: form.backup_path.trim().into(),
            identity: form.identity_path.trim().into(),
            destination: Id::new(form.approved_node.trim())
                .map_err(|_| "Enter the exact node ID to authorize this transfer.")?
                .into(),
        },
        _ => Management::Command(form.action(action)?),
    })
}

pub(super) enum Output {
    Sharing {
        library: Result<Library, String>,
        feedback: String,
    },
    RequestedLibrary(Library, Subject),
    Library(Library),
    Conversations(Vec<ChatHistorySessionSummary>),
    Participants(Vec<Subject>),
    Managed {
        reply: OperatorReply,
        refreshed: Option<Result<Library, String>>,
    },
}

impl Output {
    pub(super) fn changes_library(&self) -> bool {
        matches!(
            self,
            Self::Sharing { .. } | Self::Managed {
                refreshed: Some(_),
                ..
            }
        )
    }
}

impl CredentialForm {
    pub(super) fn request_item(&mut self, r: ItemRef) {
        self.close();
        self.requested_item = Some(r);
        self.feedback = "Open the cluster library to review access to this account.".into();
    }
    fn item(&self) -> Option<&ItemSummary> {
        self.library.as_ref()?.item(self.selected.as_ref()?)
    }
    fn navigate(&mut self, page: Page, item: Option<ItemRef>, detail: Detail) {
        self.restore_preview = None;
        self.page = page;
        self.selected = item;
        self.detail = detail;
        self.draft = None;
        self.review = None;
        self.pending = None;
        self.replicas = None;
        self.cleanup.clear();
        self.rekey_pending = false;
        self.withdraw_permit = None;
        self.directories.clear();
        self.activity = None;
        self.receipt_id.clear();
        self.reveal_field = None;
        self.reveal_target = None;
        self.reveal_until = None;
        self.candidate = None;
        self.checked = None;
        self.confirm_delete = false;
        self.passphrase.clear();
        self.value.clear();
        self.username.clear();
        self.field.clear();
        self.endpoint.clear();
        self.label.clear();
        self.recipient.clear();
        self.revealed = None;
        self.feedback.clear();
        self.touch();
    }
    pub(super) fn displaying_or_waiting_for_reveal(&self) -> bool {
        self.revealed.is_some() || matches!(self.pending, Some(Action::Reveal))
    }
    pub(super) fn dismiss_reveal(&mut self) {
        if matches!(self.pending, Some(Action::Reveal)) {
            self.pending = None;
            self.feedback.clear();
        }
        self.revealed = None;
        self.reveal_until = None;
        self.reveal_field = None;
        self.touch();
    }
    fn touch(&mut self) {
        self.reset = self.reset.wrapping_add(1);
    }
    pub(super) fn back(&mut self) -> bool {
        if self.page == Page::RestoreReview {
            self.navigate(Page::Settings, self.selected.clone(), Detail::Edit);
            return true;
        }
        if self.review.take().is_some() || self.draft.take().is_some() {
            self.passphrase.clear();
            self.pending = None;
            self.feedback.clear();
            self.touch();
            return true;
        }
        if self.page != Page::Library || self.selected.is_some() {
            self.navigate(Page::Library, None, Detail::Access);
            return true;
        }
        false
    }
    pub(super) fn open(&mut self, data: &SinomoDataDir) {
        self.requires_passphrase = sinomo_client::vault::requires_passphrase(data).unwrap_or(true);
        self.touch();
    }
    pub(super) fn close(&mut self) {
        let reset = self.reset.wrapping_add(1);
        *self = Self {
            reset,
            requires_passphrase: self.requires_passphrase,
            ..Default::default()
        };
    }
    fn install(&mut self, library: Library, select: Option<ItemRef>) {
        let selected = select
            .or_else(|| self.selected.clone())
            .filter(|r| library.item(r).is_some());
        self.library = Some(library);
        self.navigate(Page::Library, selected, Detail::Access);
    }
    pub(super) fn complete(&mut self, result: Result<Output, String>) {
        let Some(action) = self.pending.take() else {
            return;
        };
        self.touch();
        let output = match result {
            Ok(out) => out,
            Err(e) => {
                if matches!(action, Action::Restore | Action::PreviewRestore) {
                    self.navigate(Page::Settings, self.selected.clone(), Detail::Edit);
                }
                if matches!(action, Action::List | Action::ConfirmGrant) {
                    let request = self.chat_request.take();
                    let requested_item = self.requested_item.take();
                    self.close();
                    self.requested_item = requested_item;
                    self.chat_request = request;
                }
                self.feedback = if matches!(action, Action::CheckEnrollment) {
                    format!(
                        "Enrollment unavailable. Check that the target is enrolled and unlocked. {e}"
                    )
                } else {
                    e
                };
                return;
            }
        };
        match output {
            Output::Library(lib) if matches!(action, Action::OpenSharing) => {
                self.install(lib, None);
                self.page = Page::ProviderSharing;
                self.sharing_selection.clear();
            }
            Output::Sharing { library, feedback } => {
                self.library = library.ok();
                self.sharing_selection.clear();
                self.page = Page::ProviderSharing;
                self.feedback = feedback;
            }
            Output::RequestedLibrary(lib, subject) => {
                self.install(lib, None);
                self.chat_subject = Some(subject);
            }
            Output::Library(lib) => {
                let requested = self.requested_item.take();
                let absent = requested.as_ref().is_some_and(|r| lib.item(r).is_none());
                self.install(lib, requested);
                if absent {
                    self.feedback="The linked item is unavailable in this device’s library. Use an approved holder to manage it.".into();
                }
            }
            Output::Conversations(rows) => {
                if let Some(d) = self.draft.as_mut() {
                    d.conversations = rows;
                    if d.conversations.is_empty() {
                        self.feedback = "No conversations available.".into();
                    }
                }
            }
            Output::Participants(agents) => {
                if let Some(d) = self.draft.as_mut() {
                    d.agents = agents;
                    d.subject = (d.agents.len() == 1).then(|| d.agents[0].clone());
                    if d.agents.is_empty() {
                        self.feedback =
                            "No enabled agent participants in this conversation.".into();
                    }
                }
            }
            Output::Managed {
                mut reply,
                refreshed,
            } => {
                let approved_chat_request =
                    matches!(action, Action::ConfirmGrant) && self.chat_request.is_some();
                if approved_chat_request {
                    self.chat_request = None;
                    self.chat_subject = None;
                }
                if let Some(lib) = refreshed {
                    let select = reply.reference.clone();
                    let detail = self.detail;
                    let same = self.page == Page::Library
                        && self.selected.is_some()
                        && self.selected == select;
                    match lib {
                        Ok(lib) => {
                            self.install(lib, select);
                            if same && self.selected.is_some() {
                                self.detail = detail;
                            }
                        }
                        Err(_) => {
                            self.close();
                            self.feedback =
                                "Change saved. Reopen the library to refresh it.".into();
                            return;
                        }
                    }
                }
                self.feedback = match action {
                    Action::ConfirmGrant if approved_chat_request => {
                        "Access approved. Return to the conversation to continue.".into()
                    }
                    Action::CheckEnrollment => {
                        self.checked = reply.node.zip(reply.recipient).filter(|(n, key)| {
                            Some(n) == self.candidate.as_ref()
                                && self.library.as_ref().is_some_and(|l| {
                                    l.nodes.iter().any(|known| {
                                        &known.node == n && known.member_key == key.member_key
                                    })
                                })
                        });
                        if self.checked.is_some() {
                            "Enrollment verified. Review the recipient before approving custody."
                                .into()
                        } else {
                            "No matching enrollment.".into()
                        }
                    }
                    Action::Withdrawals => {
                        self.navigate(Page::Withdrawals, None, Detail::Replicas);
                        self.directories = reply.directories;
                        String::new()
                    }
                    Action::Withdraw => {
                        if let (Some(reference), Some(id)) =
                            (reply.reference, self.withdraw_permit.take())
                            && let Some(d) = self
                                .directories
                                .iter_mut()
                                .find(|d| d.reference == reference)
                        {
                            d.grants.retain(|grant| grant.id != id);
                            d.replicas.retain(|_, permit| permit != &id);
                        }
                        self.cleanup.clear();
                        self.rekey_pending = false;
                        self.replicas = None;
                        self.library = None;
                        "Access withdrawn. Check cleanup for a removed replica.".into()
                    }
                    Action::PrepareManager | Action::DisableManager => {
                        let prepared = matches!(action, Action::PrepareManager);
                        if let Some(d) = self
                            .directories
                            .iter_mut()
                            .find(|d| Some(&d.reference) == self.selected.as_ref())
                        {
                            d.manager = if prepared {
                                self.candidate.clone()
                            } else {
                                None
                            };
                        }
                        if prepared {
                            "Withdrawal device prepared. Its private directory is available on that device.".into()
                        } else {
                            "Withdrawal delegation disabled.".into()
                        }
                    }
                    Action::Status => {
                        self.replicas = Some(reply.replicas);
                        self.cleanup = reply.cleanup;
                        self.rekey_pending = reply.rekey_pending;
                        String::new()
                    }
                    Action::Reconcile => {
                        match reply
                            .record_receipt
                            .filter(|r| r.receipt.as_str() == self.receipt_id.trim())
                        {
                            Some(r) => {
                                use sinomo_runtime::api::vault::records::{
                                    RecordOutcome, ReceiptEvidence,
                                };
                                if r.outcome != RecordOutcome::Unknown
                                    && let Some((events, _)) = &mut self.activity
                                {
                                    for event in events.iter_mut().filter(|e| {
                                        e.recipient_receipt && e.invocation == r.receipt
                                    }) {
                                        event.outcome = if r.outcome == RecordOutcome::Completed {
                                            "completed"
                                        } else {
                                            "not_applied"
                                        }
                                        .into();
                                    }
                                }
                                let detail = match r.evidence {
                                    Some(ReceiptEvidence::Executor) => "Recorded by the executor.",
                                    Some(ReceiptEvidence::Recipient) => {
                                        "Confirmed by the recipient."
                                    }
                                    None => {
                                        "The recipient has not confirmed a terminal outcome. Keep this receipt before considering another submission."
                                    }
                                };
                                format!("{} · {}. {detail}", r.receipt, r.outcome.label())
                            }
                            None => "The vault did not return the requested receipt.".into(),
                        }
                    }
                    Action::Recent => {
                        self.activity = Some((reply.recent, reply.missing_audit_nodes));
                        String::new()
                    }
                    Action::Reveal => {
                        self.revealed = reply.revealed.take();
                        self.reveal_until = self.revealed.as_ref().map(|_| {
                            std::time::Instant::now() + std::time::Duration::from_secs(30)
                        });
                        String::new()
                    }
                    Action::Lock => {
                        self.close();
                        "This device is locked.".into()
                    }
                    Action::Unlock | Action::DeviceUnlock => {
                        if let Some(lib) = &mut self.library {
                            lib.unlocked = true;
                        }
                        "Execution unlocked on this device.".into()
                    }
                    Action::GenerateRecovery => reply
                        .recovery_recipient
                        .map(|r| format!("Public recovery recipient  {r}"))
                        .unwrap_or_default(),
                    Action::PreviewRestore => {
                        let selected = self.selected.clone();
                        if let Some(preview) = reply.restore_preview {
                            self.navigate(Page::RestoreReview, selected, Detail::Edit);
                            self.restore_preview = Some(preview);
                            String::new()
                        } else {
                            "The vault did not return a restore preview.".into()
                        }
                    }
                    Action::Restore => reply
                        .restored
                        .into_iter()
                        .map(|(a, b)| format!("{} → {}", a.encode(), b.encode()))
                        .collect::<Vec<_>>()
                        .join("\n"),
                    _ => "Saved.".into(),
                }
            }
        }
    }
}
fn submit(shared: &Shared, action: Action) {
    let operation = {
        let mut settings = shared.settings_mut();
        if settings.selected != Some(SettingsSection::Credentials)
            || settings.operation_pending(&SettingsOperationScope::Vault)
        {
            return;
        }
        let form = &mut settings.credentials;
        form.revealed = None;
        form.reveal_until = None;
        if matches!(action, Action::Hide) {
            form.touch();
            return;
        }
        if form.requires_passphrase
            && form.passphrase.is_empty()
            && !matches!(
                action,
                Action::DeviceUnlock
                    | Action::GenerateRecovery
                    | Action::Conversations
                    | Action::Participants
            )
        {
            form.feedback = "Enter your local vault passphrase.".into();
            form.touch();
            return;
        }
        let command = match management(form, action) {
            Ok(command) => command,
            Err(e) => {
                form.feedback = e;
                form.touch();
                return;
            }
        };
        let passphrase = SecretValue::new(std::mem::take(&mut *form.passphrase));
        if matches!(action, Action::Lock | Action::List) {
            let requested = if matches!(action, Action::List) {
                form.requested_item.take()
            } else {
                None
            };
            let chat_request = if matches!(action, Action::List) {
                form.chat_request.take()
            } else {
                None
            };
            form.close();
            form.chat_request = chat_request;
            form.requested_item = requested;
        }
        if matches!(action, Action::Conversations | Action::Participants)
            && let Some(d) = &mut form.draft
        {
            d.agents.clear();
            d.subject = None;
            if matches!(action, Action::Conversations) {
                d.conversations.clear();
                d.conversation = None;
            }
        }
        form.pending = Some(action);
        form.feedback = "Working…".into();
        form.touch();
        SettingsOperation::Vault {
            passphrase,
            command,
        }
    };
    queue_settings_operation(shared, SettingsOperationScope::Vault, operation);
}

#[cfg(test)]
mod tests;

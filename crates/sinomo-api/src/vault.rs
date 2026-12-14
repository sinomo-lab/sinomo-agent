//! Credential vault wire contracts. Secret-bearing values deliberately omit Debug.
use serde::{Deserialize, Serialize};
use sinomo_core::Id;
pub use sinomo_module_api::vault::{FirebaseAction,FirebaseProof,FirebaseSite};
use std::collections::{BTreeMap, BTreeSet};

pub const HUMAN_OPERATOR: &str = "operator/local";
pub const HUMAN_REVEAL: &str = "record.human.reveal";
pub const CHALLENGE: &str = "/vault/v1/operator/challenge";
pub const CATALOG: &str = "/vault/v1/catalog";
pub const MANAGE: &str = "/vault/v1/operator/manage";
pub const REPLICA: &str = "/vault/v1/replica";
pub const USE: &str = "/vault/v1/use";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ItemRef {
    pub item: Id,
    pub owner_key: [u8; 32],
}

/// Public placement metadata. Only opaque IDs and public wrapping keys may appear here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placement {
    pub owner_key: [u8; 32],
    pub cluster: Id,
    pub item: Id,
    pub revision: u64,
    pub recipients: BTreeMap<Id, Recipient>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recipient {
    #[serde(with = "serde_bytes")]
    pub enrollment_signature: Vec<u8>,
    pub member_key: String,
    pub wrapping_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawal: Option<withdrawal::Policy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub claims: Vec<records::ClaimSlot>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delegated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renewal: Option<RenewalProtocol>,
    pub placement: Placement,
    /// Digest of randomized ciphertext, never of a credential or a user label.
    pub ciphertext_digest: [u8; 32],
}

/// Node grants retain their original wire fields and signed representation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum GrantSource {
    Node {
        source_node: Id,
        source_member_key: String,
    },
    Cluster {
        source_cluster: Id,
    },
}

impl GrantSource {
    pub fn node(node: Id, member_key: String) -> Self {
        Self::Node {
            source_node: node,
            source_member_key: member_key,
        }
    }
    pub fn member(&self) -> Option<(&Id, &str)> {
        match self {
            Self::Node {
                source_node,
                source_member_key,
            } => Some((source_node, source_member_key)),
            Self::Cluster { .. } => None,
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct UseGrant {
    #[serde(default, skip_serializing_if = "records::GrantLifetime::ongoing")]
    pub lifetime: records::GrantLifetime,
    #[serde(flatten)]
    pub source: GrantSource,
    pub workload: String,
    pub operation: String,
    pub destination: String,
}

/// Principals for newly connected provider accounts on the selected node.
pub fn provider_use_grants(
    node: &Id,
    member_key: &str,
    scopes: impl IntoIterator<Item = (String, String)>,
) -> BTreeSet<UseGrant> {
    provider_grants_for_source(GrantSource::node(node.clone(), member_key.into()), scopes)
}

pub fn provider_grants_for_source(
    source: GrantSource,
    scopes: impl IntoIterator<Item = (String, String)>,
) -> BTreeSet<UseGrant> {
    let mut grants = BTreeSet::new();
    for (operation, destination) in scopes {
        for principal in [FOREGROUND_HOST, MODEL_HOST] {
            if principal == MODEL_HOST && operation.ends_with(".voice") {
                continue;
            }
            grants.insert(UseGrant {
                lifetime: Default::default(),
                source: source.clone(),
                workload: format!("component/{principal}"),
                operation: operation.clone(),
                destination: destination.clone(),
            });
        }
    }
    grants
}

#[derive(Serialize, Deserialize, zeroize::Zeroize, zeroize::ZeroizeOnDrop)]
pub struct SecretValue(String);

impl SecretValue {
    pub fn new(value: String) -> Self {
        Self(value)
    }
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

/// Private item fields. Deliberately has no Debug, Display or Clone implementation.
#[derive(Serialize, Deserialize)]
pub struct Item {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record: Option<records::RecordKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module_owner: Option<ModuleOwner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renewal: Option<RenewalProtocol>,
    pub label: String,
    pub value: SecretValue,
    pub grants: BTreeSet<UseGrant>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub struct ModuleOwner {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recovery_sealed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
    pub namespace: Id,
    pub module: String,
    pub isolated_recipient: Option<String>,
}

/// Ephemeral encryption keys are bound to a fresh client nonce by the local daemon.
#[derive(Serialize, Deserialize)]
pub struct Challenge {
    pub nonce: Id,
    pub recipient: String,
    #[serde(with = "serde_bytes")]
    pub signature: Vec<u8>,
}
impl Challenge {
    pub fn signed_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&("sinomo.vault.operator.v1", &self.nonce, &self.recipient))
    }
}

#[derive(Serialize, Deserialize)]
pub struct SealedCommand {
    pub nonce: Id,
    #[serde(with = "serde_bytes")]
    pub ciphertext: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
pub struct OperatorRequest {
    pub reply_nonce: Id,
    pub nonce: Id,
    pub reply_key: String,
    pub passphrase: SecretValue,
    pub command: OperatorCommand,
}

/// Private recovery metadata returned to an authenticated operator.
#[derive(Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct RestorePreview {
    pub node: Id,
    pub items: Vec<RestorePreviewItem>,
    pub review: [u8; 32],
}

#[derive(Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct RestorePreviewItem {
    pub label: String,
    pub source: ItemRef,
    pub replacement: ItemRef,
    pub already_restored: bool,
}

#[derive(Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct PublicationReview {
    pub reference: ItemRef,
    pub label: String,
    pub revision: u64,
    pub cluster: Id,
    pub owner_node: Id,
    pub holders: BTreeMap<Id, Recipient>,
}

#[derive(Serialize, Deserialize)]
pub enum OperatorCommand {
    RevealField {
        reference: ItemRef,
        field: String,
    },
    SetReveal {
        reference: ItemRef,
        node: Id,
        revision: u64,
        allow: bool,
    },
    PreviewPublication {
        reference: ItemRef,
        additional_holders: Vec<Id>,
    },
    PublishLocal {
        review: PublicationReview,
    },
    CancelPublication {
        reference: ItemRef,
    },
    PrepareWithdrawalDevice {
        reference: ItemRef,
        node: Id,
        recipient: Recipient,
    },
    DisableWithdrawalDevice {
        reference: ItemRef,
    },
    WithdrawPermit {
        reference: ItemRef,
        permit: Id,
    },
    WithdrawalDirectory,

    VerifyLocal,
    EnableUnlock {
        policy: unlock::UnlockPolicy,
        expected: Option<Id>,
        key: SecretValue,
    },
    DisableUnlock {
        id: Id,
    },
    UnlockExternal {
        id: Id,
    },
    Backup {
        references: Vec<ItemRef>,
        recipient: String,
    },
    Restore {
        archive: String,
        recovery: SecretValue,
        approve_node: Id,
    },
    Reveal {
        reference: ItemRef,
    },
    Recent {
        reference: ItemRef,
    },
    ApproveModule {
        module: String,
        artifact: String,
        recipient: Option<String>,
        previous: Option<String>,
    },
    RevokeModule {
        module: String,
    },
    CutoverLocalProviders {
        legacy: bool,
        bindings: Vec<ProviderBinding>,
    },
    AuthenticateForeground,
    BindRetainedProvider {
        provider: String,
        account: String,
        reference: ItemRef,
        legacy: bool,
        expected: Option<SecretValue>,
    },
    InspectProvider {
        reference: ItemRef,
        action: VaultAction,
    },
    CutoverProviders {
        bindings: Vec<ProviderBinding>,
    },
    ProbeProvider {
        reference: ItemRef,
        provider: ApiKeyProvider,
        endpoint: String,
        model: String,
    },
    Probe {
        reference: ItemRef,
        endpoint: String,
        model: String,
    },
    List,
    /// Private operator projection for the cluster credential library.
    Library,
    ReviewGrant {
        reference: ItemRef,
        revision: u64,
        grant: UseGrant,
        revoke: bool,
    },
    CheckEnrollment {
        node: Id,
    },
    PlacementStatus {
        reference: ItemRef,
    },
    Edit {
        reference: ItemRef,
        change: ItemEdit,
    },
    Enroll,
    Unlock,
    Lock,
    Identity,
    ImportProvider {
        source: ProviderImportSource,
        item: Item,
        recipients: BTreeMap<Id, Recipient>,
    },
    Create {
        item: Item,
        recipients: BTreeMap<Id, Recipient>,
    },
    Grant {
        reference: ItemRef,
        grant: UseGrant,
    },
    Delete {
        reference: ItemRef,
    },
    Sync {
        reference: ItemRef,
        target: Id,
    },
    ConnectProvider {
        target: provider::ProviderAccountTarget,
        credential: provider::ProviderCredential,
        scopes: Vec<(String, String)>,
    },
    PreviewRestore {
        archive: String,
        recovery: SecretValue,
        approve_node: Id,
    },
    ConfirmRestore {
        archive: String,
        recovery: SecretValue,
        approve_node: Id,
        review: [u8; 32],
    },
    ImportLegacyArchive {
        archive: String,
        recovery: SecretValue,
        review: Option<[u8; 32]>,
    },
    ReconcileRecord {
        reference: ItemRef,
        receipt: Id,
    },
}

#[derive(Default, Serialize, Deserialize)]
pub struct OperatorReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<PublicationReview>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_receipt: Option<records::RecordReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_preview: Option<RestorePreview>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub directories: Vec<withdrawal::Directory>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cleanup: Vec<withdrawal::CleanupStatus>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rekey_pending: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grant_nodes: Vec<GrantNode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_unlocked: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_recipient: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restored: Vec<(ItemRef, ItemRef)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_audit_nodes: Vec<Id>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent: Vec<records::AuditEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revealed: Option<SecretValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreground: Option<ForegroundTicket>,
    #[serde(default)]
    pub may_retire_source: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_result: Option<serde_json::Value>,
    pub replicas: BTreeMap<Id, ReplicaState>,
    pub items: Vec<ItemSummary>,
    pub node: Option<Id>,
    pub recipient: Option<Recipient>,
    pub reference: Option<ItemRef>,
}

#[derive(Serialize, Deserialize)]
pub struct Transfer {
    pub reference: ItemRef,
    #[serde(with = "serde_bytes")]
    pub envelope: Vec<u8>,
}

pub const FETCH: &str = "/vault/v1/fetch";
pub const WRITER_PROTOCOL: &str = "/vault/v1/writer/protocol";
pub const VERIFY_PROVIDER: &str = "/vault/v1/provider/verify-import";
pub const ENROLLMENT: &str = "/vault/v1/replica/enrollment";
pub const READY: &str = "/vault/v1/ready";
pub const FORWARD: &str = "/vault/v1/use/forward";
pub const CONFIRM: &str = "/vault/v1/use/confirm";
pub const MODEL_HOST: &str = "sinomo-model-credentials";

#[derive(Serialize, Deserialize)]
pub struct UseRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub participant: Option<Id>,
    pub reference: ItemRef,
    /// Set by the trusted model host when an agent turn is executing.
    pub agent: Option<Id>,
    pub action: VaultAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApiKeyProvider {
    Openai,
    Anthropic,
    Deepseek,
    Gemini,
    Nvidia,
    Grok,
    Kimi,
    OpenRouter,
    Qwen,
    Zai,
}
impl ApiKeyProvider {
    pub fn from_id(id: &str) -> Option<Self> {
        Some(match id {
            "openai" => Self::Openai,
            "anthropic" => Self::Anthropic,
            "deepseek" => Self::Deepseek,
            "gemini" => Self::Gemini,
            "nvidia" => Self::Nvidia,
            "grok" => Self::Grok,
            "kimi" => Self::Kimi,
            "openrouter" => Self::OpenRouter,
            "qwen" => Self::Qwen,
            "zai" => Self::Zai,
            _ => return None,
        })
    }
    pub fn id(self) -> &'static str {
        match self {
            Self::Openai => "openai",
            Self::Anthropic => "anthropic",
            Self::Deepseek => "deepseek",
            Self::Gemini => "gemini",
            Self::Nvidia => "nvidia",
            Self::Grok => "grok",
            Self::Kimi => "kimi",
            Self::OpenRouter => "openrouter",
            Self::Qwen => "qwen",
            Self::Zai => "zai",
        }
    }
    pub fn models_operation(self) -> &'static str {
        match self {
            Self::Openai => "provider.openai.models",
            Self::Anthropic => "provider.anthropic.models",
            Self::Deepseek => "provider.deepseek.models",
            Self::Gemini => "provider.gemini.models",
            Self::Nvidia => "provider.nvidia.models",
            Self::Grok => "provider.grok.models",
            Self::Kimi => "provider.kimi.models",
            Self::OpenRouter => "provider.openrouter.models",
            Self::Qwen => "provider.qwen.models",
            Self::Zai => "provider.zai.models",
        }
    }
    pub fn chat_operation(self) -> &'static str {
        match self {
            Self::Openai => "provider.openai.chat",
            Self::Anthropic => "provider.anthropic.chat",
            Self::Deepseek => "provider.deepseek.chat",
            Self::Gemini => "provider.gemini.chat",
            Self::Nvidia => "provider.nvidia.chat",
            Self::Grok => "provider.grok.chat",
            Self::Kimi => "provider.kimi.chat",
            Self::OpenRouter => "provider.openrouter.chat",
            Self::Qwen => "provider.qwen.chat",
            Self::Zai => "provider.zai.chat",
        }
    }
}
#[derive(Serialize, Deserialize)]
pub enum VaultAction {
    DescribeRecord,
    Record {
        binding: records::RecordBinding,
        invocation: Id,
        invoice: Option<String>,
    },
    Firebase {
        endpoint: String,
        site: sinomo_module_api::vault::FirebaseSite,
        action: sinomo_module_api::vault::FirebaseAction,
        expected_release: Option<String>,
        version: Option<String>,
        confirm_site: Option<String>,
    },
    Voice {
        provider: VoiceProvider,
        endpoint: String,
        handle: Option<VoiceHandle>,
        command: VoiceCommand,
    },
    OpenAiHosted {
        kind: HostedOperation,
        endpoint: String,
        arguments: serde_json::Value,
    },
    OAuth {
        provider: RenewalProtocol,
        kind: OAuthOperation,
        endpoint: String,
        input: serde_json::Value,
    },
    ProviderModels {
        provider: ApiKeyProvider,
        endpoint: String,
        cursor: Option<String>,
    },
    ProviderChat {
        provider: ApiKeyProvider,
        endpoint: String,
        payload: serde_json::Value,
    },
    DeepSeekChat {
        endpoint: String,
        payload: serde_json::Value,
    },
}
impl VaultAction {
    pub fn operation(&self) -> &'static str {
        match self {
            Self::DescribeRecord => "record.describe",
            Self::Record { binding, .. } => binding.operation.name(),
            Self::Firebase { action, .. } => action.operation(),
            Self::Voice { provider, .. } => match provider {
                VoiceProvider::OpenAi => "provider.openai.voice",
                VoiceProvider::Codex => "provider.codex.voice",
            },
            Self::OpenAiHosted { kind, .. } => kind.operation(),
            Self::OAuth { provider, kind, .. } => provider.operation(*kind),
            Self::ProviderModels { provider, .. } => provider.models_operation(),
            Self::DeepSeekChat { .. } => ApiKeyProvider::Deepseek.chat_operation(),
            Self::ProviderChat { provider, .. } => provider.chat_operation(),
        }
    }
    pub fn destination(&self) -> &str {
        match self {
            Self::DescribeRecord => "",
            Self::Record { binding, .. } => &binding.destination,
            Self::Firebase { endpoint, .. } | Self::Voice { endpoint, .. } => endpoint,
            Self::OpenAiHosted { endpoint, .. } => endpoint,
            Self::OAuth { endpoint, .. } => endpoint,
            Self::ProviderModels { endpoint, .. }
            | Self::DeepSeekChat { endpoint, .. }
            | Self::ProviderChat { endpoint, .. } => endpoint,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct ForwardUse {
    pub operation_id: Id,
    pub executor: Id,
    pub workload: String,
    pub request: UseRequest,
}

#[derive(Serialize, Deserialize)]
pub struct ConfirmUse {
    pub operation_id: Id,
    pub digest: [u8; 32],
}

impl ItemRef {
    pub fn encode(&self) -> String {
        format!(
            "{}.{}",
            self.item,
            blake3::Hash::from_bytes(self.owner_key).to_hex()
        )
    }
    pub fn parse(value: &str) -> Option<Self> {
        let (id, owner) = value.split_once('.')?;
        Some(Self {
            item: id.parse().ok()?,
            owner_key: *blake3::Hash::from_hex(owner).ok()?.as_bytes(),
        })
    }
}

impl Recipient {
    pub fn enrollment_message(
        &self,
        cluster: &Id,
        node: &Id,
    ) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&(
            "sinomo.vault.enrollment.v1",
            cluster,
            node,
            &self.member_key,
            &self.wrapping_key,
        ))
    }
}
impl Placement {
    pub fn item_ref(&self) -> ItemRef {
        ItemRef {
            item: self.item.clone(),
            owner_key: self.owner_key,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub enum ItemEdit {
    /// Replace the reviewed Chat and Models permissions for current and future members.
    SetProviderSharing {
        revision: u64,
        scopes: BTreeSet<(String, String)>,
    },
    SetField {
        name: String,
        value: SecretValue,
    },
    ReplaceLogin(records::LoginValue),
    Rename(String),
    Rotate(SecretValue),
    Revoke(UseGrant),
    Approve { node: Id, recipient: Recipient },
    Remove { node: Id },
}

#[derive(Clone, Serialize, Deserialize)]
pub struct GrantNode {
    pub node: Id,
    pub name: String,
    pub member_key: String,
}

#[derive(Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum LibraryKind {
    #[default]
    Secret,
    /// Only the cluster catalog entry is visible on this node.
    Protected,
    Note,
    Login {
        endpoint: String,
    },
    Fields {
        names: Vec<String>,
    },
    Subscription {
        provider: String,
    },
    Module,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ItemSummary {
    /// Cluster-visible provider/account names linked to this reference.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provider_accounts: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reveal_nodes: Vec<Id>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub publication_pending: bool,
    #[serde(default)]
    pub kind: LibraryKind,
    #[serde(default)]
    pub owned_here: bool,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub unavailable_once: BTreeSet<Id>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module_workload: Option<String>,
    pub reference: ItemRef,
    pub label: String,
    pub revision: u64,
    pub holders: Vec<Id>,
    pub grants: Vec<UseGrant>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaState {
    Current([u8; 32]),
    Pending,
    Locked,
    Unavailable,
}

/// Nonsecret identity of a retained source. The vault pins a private, keyed
/// fingerprint of its value before publishing an item reference.
#[derive(Serialize, Deserialize)]
pub struct ProviderImportSource {
    pub provider: String,
    pub account: String,
    pub location: ProviderImportLocation,
}
#[derive(Serialize, Deserialize)]
pub enum ProviderImportLocation {
    ClusterAccount,
    LocalAccount,
    LegacyLocalAccount,
    CredentialFile,
    LegacyCredentialFile,
    Environment,
}

/// Only typed outcomes return from an executor. Upstream errors can contain echoed headers.
#[derive(Debug, Serialize, Deserialize)]
pub enum CredentialEffectError {
    Invalid,
    RefreshRequired,
    ReauthenticationRequired,
    Unavailable,
    Uncertain,
    Upstream(u16),
}
pub type CredentialEffectFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<serde_json::Value, CredentialEffectError>>
            + Send
            + 'a,
    >,
>;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderBinding {
    pub provider: String,
    pub account: String,
    pub holder: Id,
    pub reference: ItemRef,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct VerifyProviderBinding {
    pub cluster: Id,
    pub source_revision: u64,
    pub binding: ProviderBinding,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RenewalProtocol {
    Codex,
    Claude,
    GitHubCopilot,
    GoogleCloud,
}

pub type CredentialRefreshFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<SecretValue, CredentialEffectError>> + Send + 'a>,
>;
pub const FETCH_RENEWAL: &str = "/vault/v1/renewal/fetch";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OAuthOperation {
    Chat,
    Models,
    Usage,
    Image,
    ImageEdit,
    Search,
}
impl RenewalProtocol {
    pub fn from_provider(provider: &str) -> Option<Self> {
        Some(match provider {
            "codex" => Self::Codex,
            "claude" => Self::Claude,
            "github-copilot" => Self::GitHubCopilot,
            _ => return None,
        })
    }
    pub fn provider(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::GitHubCopilot => "github-copilot",
            Self::GoogleCloud => "google-cloud",
        }
    }
    pub fn operation(self, op: OAuthOperation) -> &'static str {
        match (self, op) {
            (Self::Codex, OAuthOperation::Chat) => "provider.codex.chat",
            (Self::Claude, OAuthOperation::Chat) => "provider.claude.chat",
            (Self::GitHubCopilot, OAuthOperation::Chat) => "provider.github-copilot.chat",
            (Self::Codex, OAuthOperation::Models) => "provider.codex.models",
            (Self::Claude, OAuthOperation::Models) => "provider.claude.models",
            (Self::GitHubCopilot, OAuthOperation::Models) => "provider.github-copilot.models",
            (Self::Claude, OAuthOperation::Usage) => "provider.claude.usage",
            (Self::Codex, OAuthOperation::Usage) => "provider.codex.usage",
            (Self::GitHubCopilot, OAuthOperation::Usage) => "provider.github-copilot.usage",
            (Self::Codex, OAuthOperation::Image) => "provider.codex.image",
            (Self::Codex, OAuthOperation::ImageEdit) => "provider.codex.image-edit",
            (Self::Codex, OAuthOperation::Search) => "provider.codex.search",
            _ => "unsupported.oauth.operation",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HostedOperation {
    Image,
    ImageEdit,
    Search,
}
impl HostedOperation {
    pub fn operation(self) -> &'static str {
        match self {
            Self::Image => "provider.openai.image",
            Self::ImageEdit => "provider.openai.image-edit",
            Self::Search => "provider.openai.search",
        }
    }
}

pub const FOREGROUND: &str = "/vault/v1/foreground/use";
pub const FOREGROUND_HOST: &str = "sinomo-foreground-provider";
/// Only delivered within the authenticated operator reply. A foreground ticket
/// can submit provider operations under the foreground workload's own grants.
#[derive(Serialize, Deserialize)]
pub struct ForegroundTicket {
    pub id: Id,
    pub key: SecretValue,
}
#[derive(Serialize, Deserialize)]
pub struct ForegroundCall {
    pub ticket: Id,
    pub sequence: u64,
    #[serde(with = "serde_bytes")]
    pub sealed: Vec<u8>,
}

pub mod channel;
pub mod records;
pub mod withdrawal;
pub mod provider;
pub mod unlock;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoiceProvider {
    OpenAi,
    Codex,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoiceHandle {
    pub node: Id,
    pub session: Id,
}
#[derive(Serialize, Deserialize, Clone)]
pub enum VoiceCommand {
    Open {
        config: serde_json::Value,
    },
    Audio {
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
        force_listen: bool,
    },
    Video {
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
        metadata: serde_json::Value,
    },
    Tool {
        call_id: String,
        output: String,
        respond: bool,
    },
    Flush,
    Respond,
    Receive {
        timeout_ms: u64,
    },
    Close,
}

/// Established by the credential holder after quorum and workload checks.
#[derive(Clone, PartialEq, Eq)]
pub struct EffectIdentity {
    pub node: Id,
    pub source: Id,
    pub workload: String,
    pub item: ItemRef,
    pub policy_revision: u64,
}
pub type CredentialGuardFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(), CredentialEffectError>> + Send + 'a>,
>;
pub type CredentialGuard<'a> = dyn Fn() -> CredentialGuardFuture<'a> + Send + Sync + 'a;
pub type ReceiptStatusFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = records::RecordOutcome> + Send + 'a>>;
pub trait CredentialEffects: Send + Sync {
    fn execute_checked<'a>(
        &'a self,
        identity: &'a EffectIdentity,
        action: &'a VaultAction,
        value: &'a SecretValue,
        guard: &'a CredentialGuard<'a>,
    ) -> CredentialEffectFuture<'a> {
        Box::pin(async move {
            guard().await?;
            self.execute(identity, action, value).await
        })
    }
    fn record_status<'a>(
        &'a self,
        _endpoint: &'a str,
        _receipt: &'a Id,
        _guard: &'a CredentialGuard<'a>,
    ) -> ReceiptStatusFuture<'a> {
        Box::pin(async { records::RecordOutcome::Unknown })
    }
    fn redeem_firebase<'a>(
        &'a self,
        _proof: &'a sinomo_module_api::vault::FirebaseProof,
        _code: &'a str,
        _client_secret: Option<&'a str>,
    ) -> CredentialRefreshFuture<'a> {
        Box::pin(async { Err(CredentialEffectError::Invalid) })
    }
    fn execute<'a>(
        &'a self,
        identity: &'a EffectIdentity,
        action: &'a VaultAction,
        value: &'a SecretValue,
    ) -> CredentialEffectFuture<'a>;
    fn invalidate(&self, item: Option<&ItemRef>, keep_revision: Option<u64>);
}

pub const ACTIONS: &str = "/vault/v1/actions";

pub const AUDIT_QUERY: &str = "/vault/v1/audit/read";

pub const WRITER_APPROVE: &str = "/vault/v1/writer/approve";
#[derive(Serialize, Deserialize)]
pub struct WriterApprovalRequest {
    pub cluster: Id,
    pub voter: Id,
    pub operation: Id,
    pub digest: [u8; 32],
}

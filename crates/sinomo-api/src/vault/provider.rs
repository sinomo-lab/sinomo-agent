//! Nonsecret account identity and the private operator command used to connect it.
use super::{ApiKeyProvider, ItemRef, LibraryKind, RenewalProtocol, SecretValue};
use serde::{Deserialize, Serialize};

pub const BINDING_STATUS: &str = "/vault/v1/provider/binding-status";

pub const CHAT_ACCESS: &str = "/vault/v1/provider/chat-access";
pub const HOLDER_CHAT_ACCESS: &str = "/vault/v1/provider/holder-chat-access";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatScope {
    pub reference: ItemRef,
    pub operation: String,
    pub destination: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChatAccess {
    Authorized,
    NeedsAccess { owner: Option<sinomo_core::Id> },
    Missing,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BindingStatus {
    Present,
    Missing,
    Unavailable,
}

/// Compare the binding and destination shown in Providers before committing.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountExpectation {
    New,
    Existing { reference: Option<String> },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderAccountTarget {
    pub provider: String,
    /// An empty name on a new connection lets the vault name the authenticated account.
    pub account: String,
    pub base: Option<String>,
    pub model: Option<String>,
    /// Optional routing preference saved with a newly connected OpenRouter account.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub openrouter_upstreams: String,
    pub expected: AccountExpectation,
}
#[derive(Serialize, Deserialize)]
pub enum ProviderCredential {
    Saved { reference: ItemRef, revision: u64 },
    New(SecretValue),
}

pub fn compatible(provider: &str, kind: &LibraryKind) -> bool {
    match kind {
        LibraryKind::Secret => ApiKeyProvider::from_id(provider).is_some(),
        LibraryKind::Subscription { provider: issuer } => {
            issuer == provider
                && matches!(RenewalProtocol::from_provider(provider), Some(p) if p != RenewalProtocol::GoogleCloud)
        }
        _ => false,
    }
}

/// Provider operations offered by the cluster-wide Chat preset.
pub fn sharing_provider(operation: &str) -> Option<&str> {
    let (provider, kind) = operation.strip_prefix("provider.")?.split_once('.')?;
    (matches!(kind, "chat" | "models") && supports_operation(provider, operation))
        .then_some(provider)
}

pub fn destination_approved<'a>(
    grants: impl IntoIterator<Item = &'a super::UseGrant>,
    operation: &str,
    destination: &str,
) -> bool {
    grants
        .into_iter()
        .any(|g| g.operation == operation && g.destination == destination)
}

pub fn supports_operation(provider: &str, op: &str) -> bool {
    use super::{HostedOperation, OAuthOperation};
    if let Some(p) = ApiKeyProvider::from_id(provider) {
        return op == p.chat_operation()
            || op == p.models_operation()
            || (p == ApiKeyProvider::Openai
                && (op == "provider.openai.voice"
                    || [
                        HostedOperation::Image,
                        HostedOperation::ImageEdit,
                        HostedOperation::Search,
                    ]
                    .iter()
                    .any(|k| k.operation() == op)));
    }
    if let Some(p) =
        RenewalProtocol::from_provider(provider).filter(|p| *p != RenewalProtocol::GoogleCloud)
    {
        return op.starts_with(&format!("provider.{provider}."))
            && ((p == RenewalProtocol::Codex && op == "provider.codex.voice")
                || [
                    OAuthOperation::Chat,
                    OAuthOperation::Models,
                    OAuthOperation::Usage,
                    OAuthOperation::Image,
                    OAuthOperation::ImageEdit,
                    OAuthOperation::Search,
                ]
                .iter()
                .any(|&k| p.operation(k) == op));
    }
    false
}

impl ProviderAccountTarget {
    pub fn for_config(config: &crate::lm::ModelConfig, provider: &str, account: &str) -> Self {
        let account = crate::lm::normalize_provider_account_name(Some(account));
        let existing = config.accounts.iter().find(|a| {
            crate::lm::normalize_model_provider(&a.provider).as_deref() == Some(provider)
                && crate::lm::normalize_provider_account_name(Some(&a.account)) == account
        });
        Self {
            provider: provider.into(),
            account,
            base: existing.and_then(|a| a.api_base_url.clone()),
            model: existing.and_then(|a| a.default_model.clone()),
            openrouter_upstreams: String::new(),
            expected: existing.map_or(AccountExpectation::New, |a| AccountExpectation::Existing {
                reference: a.credential_ref.clone(),
            }),
        }
    }
}

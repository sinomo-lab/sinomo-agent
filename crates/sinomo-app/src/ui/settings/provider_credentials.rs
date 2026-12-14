//! Provider setup accepts private credentials on the protected account form.
use super::*;
use sinomo_runtime::api::vault::{
    self, ItemRef, OperatorCommand, SecretValue,
    provider::{AccountExpectation, ProviderAccountTarget, ProviderCredential},
};
use zeroize::Zeroizing;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    NewKey,
    SignIn,
}
pub(super) struct Editor {
    target: ProviderAccountTarget,
    mode: Mode,
    key: Zeroizing<String>,
    login: Option<sinomo_lm::ClaudePkceLogin>,
    passphrase: Zeroizing<String>,
    requires_passphrase: bool,
    scopes: Vec<(String, String)>,
    error: Option<String>,
}
impl Editor {
    pub(super) fn matches_login(&self, account: Option<&(String, String)>) -> bool {
        account.is_some_and(|(p, a)| p == &self.target.provider && a == &self.target.account)
    }
}
fn claude() -> sinomo_lm::ClaudeProvider {
    sinomo_lm::ClaudeProvider::new(sinomo_lm::ClaudeConfig {
        credentials_path: None,
        ..Default::default()
    })
}
pub(super) enum Input {
    Credential(ProviderCredential),
    Authorization {
        login: sinomo_lm::ClaudePkceLogin,
        code: SecretValue,
    },
}
pub(super) struct Request {
    target: ProviderAccountTarget,
    input: Input,
    passphrase: SecretValue,
}
impl Request {
    pub(super) fn execute(self, backend: &Backend) -> SettingsOperationPayload {
        let Self {
            target,
            input,
            passphrase,
        } = self;
        SettingsOperationPayload::Providers((|| {
            let scopes = sinomo_lm::vault::provider_connection_scopes(&target)?;
            let new = matches!(target.expected, AccountExpectation::New);
            let provider = target.provider.clone();
            let requested_name = target.account.clone();
            let credential = match input {
                Input::Credential(credential) => credential,
                Input::Authorization { login, code } => {
                    sinomo_client::vault::manage(
                        &backend.data_dir,
                        SecretValue::new(passphrase.expose_secret().into()),
                        OperatorCommand::Identity,
                    )?;
                    let tokens = claude()
                        .exchange_pkce_login(&login, code.expose_secret())
                        .map_err(|_| "Provider authorization failed. Start sign-in again.")?;
                    ProviderCredential::New(SecretValue::new(
                        serde_json::to_string(&tokens)
                            .map_err(|_| "Invalid provider authorization.")?,
                    ))
                }
            };
            let reply = sinomo_client::vault::manage(
                &backend.data_dir,
                passphrase,
                OperatorCommand::ConnectProvider {
                    target,
                    scopes,
                    credential,
                },
            )?;
            let refresh_error = |e: String| {
                format!("Credential connected. Refresh Providers to reload the account. {e}")
            };
            let account = reply.provider_account.unwrap_or(requested_name);
            mark_provider_health_stale(backend.config.as_ref(), &provider, &account)
                .map_err(&refresh_error)?;
            let effect = if new {
                ProviderOperationEffect::Added {
                    provider,
                    account,
                    uses_device_login: false,
                }
            } else {
                ProviderOperationEffect::Updated {
                    provider,
                    account,
                    message: "Provider credential connected".into(),
                    saved_draft: None,
                    invalidates_health: true,
                }
            };
            provider_operation_success(backend, effect).map_err(refresh_error)
        })())
    }
}
impl SettingsState {
    pub(super) fn provider_credential_error(&mut self, error: String) {
        if let Some(editor) = &mut self.provider_editor {
            editor.error = Some(error);
            self.provider_editor_epoch = self.provider_editor_epoch.wrapping_add(1);
        }
    }
    fn start_provider_editor(&mut self, target: ProviderAccountTarget, mode: Mode) {
        let result: Result<Editor, String> = (|| {
            if !self.selected_settings_node_is_local() {
                return Err("Connect credentials on the selected node.".into());
            }
            let scopes = sinomo_lm::vault::provider_connection_scopes(&target).unwrap_or_default();
            let login = if mode == Mode::SignIn && target.provider == "claude" {
                Some(
                    claude()
                        .begin_pkce_login()
                        .map_err(|_| "Could not start Claude sign-in.")?,
                )
            } else {
                None
            };
            Ok(Editor {
                target,
                mode,
                login,
                key: Default::default(),
                passphrase: Default::default(),
                requires_passphrase: sinomo_client::vault::requires_passphrase(&self.data_dir)?,
                scopes,
                error: None,
            })
        })();
        match result {
            Ok(editor) => {
                self.provider_editor = Some(editor);
                self.provider_add_error = None;
                self.provider_action_error = None;
            }
            Err(e) => {
                self.provider_add_error = Some(e.clone());
                self.provider_action_error = Some(e);
            }
        }
        self.provider_editor_epoch = self.provider_editor_epoch.wrapping_add(1);
    }
    pub(crate) fn provider_editor_active(&self) -> bool {
        self.provider_editor.is_some()
    }
    pub(crate) fn close_provider_editor(&mut self) {
        self.provider_editor = None;
        self.pending_operations
            .remove(&SettingsOperationScope::ProviderCredentials);
        self.provider_editor_epoch = self.provider_editor_epoch.wrapping_add(1);
    }
    fn new_provider_target(&self) -> ProviderAccountTarget {
        ProviderAccountTarget {
            provider: self.provider_add_provider().into(),
            account: self.provider_add_account.trim().into(),
            base: trimmed(&self.provider_add_base_url),
            model: trimmed(&self.provider_add_model),
            openrouter_upstreams: self.provider_add_upstreams.clone(),
            expected: AccountExpectation::New,
        }
    }

    pub(super) fn start_add_credentials(&mut self) {
        self.close_provider_editor();
        let provider = self.provider_add_provider();
        let mode = if vault::ApiKeyProvider::from_id(provider).is_some() {
            Mode::NewKey
        } else if provider_uses_device_login(provider) || provider == "claude" {
            Mode::SignIn
        } else {
            return;
        };
        self.start_provider_editor(self.new_provider_target(), mode);
    }

    pub(super) fn update_add_credentials(&mut self) {
        if !self.provider_add_open {
            return;
        }
        let target = self.new_provider_target();
        if let Some(editor) = &mut self.provider_editor {
            editor.scopes =
                sinomo_lm::vault::provider_connection_scopes(&target).unwrap_or_default();
            editor.target = target;
            editor.error = None;
            self.provider_editor_epoch = self.provider_editor_epoch.wrapping_add(1);
        }
    }

    pub(super) fn edit_credential(&mut self, index: usize, mode: Mode) {
        let Some(f) = self.provider_forms.get(index) else {
            return;
        };
        if f.credential_ref.is_some()
            && !matches!(
                f.chat_access,
                Some(
                    vault::provider::ChatAccess::Authorized | vault::provider::ChatAccess::Missing
                )
            )
        {
            self.provider_action_error =
                Some("Review this device’s account access in Providers.".into());
            return;
        }
        let target = ProviderAccountTarget {
            provider: f.provider.clone(),
            account: f.account.clone(),
            base: trimmed(&f.api_base_url),
            model: trimmed(&f.default_model),
            openrouter_upstreams: String::new(),
            expected: AccountExpectation::Existing {
                reference: f.credential_ref.clone(),
            },
        };
        self.start_provider_editor(target, mode);
    }
    pub(super) fn open_used_account(&mut self, provider: &str, account: &str) {
        self.open(SettingsSection::Providers);
        self.close_provider_add();
        let key = provider_account_key(provider, account);
        self.provider_detail_expanded = vec![key];
    }
    pub(super) fn manage_linked_item(&mut self, index: usize) {
        let Some(r) = self
            .provider_forms
            .get(index)
            .and_then(|f| f.credential_ref.as_deref())
            .and_then(ItemRef::parse)
        else {
            return;
        };
        self.open(SettingsSection::Credentials);
        self.credentials.request_item(r);
    }
}
fn trimmed(value: &str) -> Option<String> {
    let s = value.trim();
    (!s.is_empty()).then(|| s.to_owned())
}
fn run(s: &Shared) {
    let request = {
        let mut st = s.settings_mut();
        if st.domain_pending(SettingsOperationDomain::Providers) {
            return;
        }
        let duplicate = st.provider_editor.as_ref().is_some_and(|e| {
            e.mode == Mode::NewKey
                && matches!(e.target.expected, AccountExpectation::New)
                && st
                    .provider_forms
                    .iter()
                    .any(|f| f.provider == e.target.provider && f.account == e.target.account)
        });
        let Some(e) = &mut st.provider_editor else {
            return;
        };
        let task = (|| {
            if e.scopes.is_empty() {
                sinomo_lm::vault::provider_connection_scopes(&e.target)?;
                return Err("Check the provider endpoint.".into());
            }
            if duplicate {
                return Err(
                    "This name is in use. Leave the account name empty to assign one automatically."
                        .into(),
                );
            }
            if e.requires_passphrase && e.passphrase.is_empty() {
                return Err("Enter the local vault passphrase.".into());
            }
            let target = e.target.clone();
            let input = match e.mode {
                Mode::NewKey => {
                    if e.key.trim().is_empty() {
                        return Err("Enter an API key.".into());
                    }
                    Input::Credential(ProviderCredential::New(SecretValue::new(std::mem::take(
                        &mut *e.key,
                    ))))
                }
                Mode::SignIn => {
                    if e.key.trim().is_empty() {
                        return Err("Enter the authorization code from Claude.".into());
                    }
                    Input::Authorization {
                        login: e.login.clone().ok_or("Start sign-in again.")?,
                        code: SecretValue::new(std::mem::take(&mut *e.key)),
                    }
                }
            };
            Ok(Request {
                target,
                input,
                passphrase: SecretValue::new(std::mem::take(&mut *e.passphrase)),
            })
        })();
        e.error = task.as_ref().err().cloned();
        st.provider_editor_epoch = st.provider_editor_epoch.wrapping_add(1);
        match task {
            Ok(q) => q,
            Err(_) => return,
        }
    };
    queue_settings_operation(
        s,
        SettingsOperationScope::ProviderCredentials,
        SettingsOperation::ProviderCredentials(request),
    );
}
pub(super) fn view(s: &Shared, r: &ThemeReader, adding: bool) -> impl Widget + use<> {
    let enabled = settings_projection(s, "provider credential form", |snapshot| {
        (
            snapshot.provider_editor_epoch,
            snapshot.providers.pending,
            snapshot.provider_editor_open,
        )
    });
    let s = s.clone();
    let r = r.clone();
    RebuildOnChange::key_from(enabled, move |(_, pending, open)| {
        let settings = s.settings();
        let Some(e) = settings
            .provider_editor
            .as_ref()
            .filter(|e| *open && matches!(e.target.expected, AccountExpectation::New) == adding)
        else {
            return WidgetPod::new(Label::new(""));
        };
        let name = provider_display_name(&e.target.provider);
        let mut body = FieldGroup::new()
            .gap(10.0)
            .fill_width(true)
            .max_width(650.0);
        if adding
            && let Some(form) = settings.provider_forms.iter().find(|f| {
                f.provider == e.target.provider
                    && (e.target.account.is_empty() || f.account == e.target.account)
            })
        {
            let state = s.clone();
            let (provider, account) = (form.provider.clone(), form.account.clone());
            let needs_sign_in = e.mode == Mode::SignIn
                && (form.credential_ref.is_none()
                    || form.chat_access == Some(vault::provider::ChatAccess::Missing));
            let action = if needs_sign_in {
                "Sign in to this account"
            } else {
                "View account access"
            };
            body = body
                .with_child(primary_label(
                    &s,
                    format!("{name} · {account} is already configured."),
                ))
                .with_child(
                    sui::Button::new(action)
                        .theme_when(clone_reader(&r))
                        .on_press(move || {
                            let mut st = state.settings_mut();
                            st.open_used_account(&provider, &account);
                            if needs_sign_in
                                && let Some(index) = st
                                    .provider_forms
                                    .iter()
                                    .position(|f| f.provider == provider && f.account == account)
                            {
                                st.edit_credential(index, Mode::SignIn);
                            }
                        }),
                );
        }
        if !adding {
            body = body.with_child(crate::ui::provider_icons::with_label(
                &s, &e.target.provider, section_label(&s, format!("{name} · {}", e.target.account)),
            ));
        }
        if let Some(login) = settings
            .device_login
            .as_ref()
            .filter(|l| l.provider == e.target.provider && l.account == e.target.account)
        {
            match &login.status {
                DeviceLoginStatus::Starting => {
                    return WidgetPod::new(body.with_child(muted_label(&s, "Starting sign-in…")));
                }
                DeviceLoginStatus::Prompt {
                    verification_uri,
                    user_code,
                } => {
                    return WidgetPod::new(
                        body.with_child(device_login_code_control(&s, &r, user_code.clone()))
                            .with_child(
                                sui::Link::new("Open sign-in page", verification_uri.clone())
                                    .on_open(open_provider_login_url),
                            ),
                    );
                }
                DeviceLoginStatus::Failed(reason) => {
                    body = body.with_child(primary_label(&s, reason.clone()))
                }
                DeviceLoginStatus::Done => (),
            }
        }
        if let Some(error) = &e.error {
            body = body.with_child(primary_label(&s, error.clone()));
        }
        if *pending {
            return WidgetPod::new(body.with_child(muted_label(&s, "Working…")));
        }
        if e.target.provider == "openrouter" {
            body=body.with_child(muted_label(&s,"OpenRouter routes prompts to upstream model providers. Leave the list blank to use the routing allowed by your key."));
        } else if e.target.provider == "qwen" {
            body = body.with_child(muted_label(
                &s,
                "Use the Model Studio endpoint for the region and workspace that issued your key.",
            ));
        }
        if e.mode == Mode::NewKey || e.login.is_some() {
            if let Some(login) = &e.login {
                let state = s.clone();
                body = body.with_child(
                    sui::Link::new("Open Claude sign-in", login.authorization_url.clone())
                        .theme_when(clone_reader(&r))
                        .on_open(move |url| {
                            if open_external_url(url).is_err() {
                                let mut st = state.settings_mut();
                                if let Some(e) = &mut st.provider_editor {
                                    e.error = Some("Could not open the sign-in page.".into());
                                }
                                st.provider_editor_epoch = st.provider_editor_epoch.wrapping_add(1);
                            }
                        }),
                );
            }
            let state = s.clone();
            body = body.with_child(
                PasswordInput::new("provider-private-key")
                    .placeholder(if e.login.is_some() {
                        "Authorization code with state"
                    } else {
                        "API key"
                    })
                    .value(e.key.to_string())
                    .theme_when(clone_reader(&r))
                    .on_change(move |v| {
                        if let Some(e) = &mut state.settings_mut().provider_editor {
                            e.key = Zeroizing::new(v)
                        }
                    }),
            );
        }
        let mut capabilities = std::collections::BTreeSet::new();
        let mut destinations = FieldGroup::new().gap(4.0);
        for (operation, url) in &e.scopes {
            let name = credentials::operation_name(operation);
            let action = name
                .split_once(" · ")
                .map_or(name.as_str(), |(_, action)| action);
            capabilities.insert(action.to_owned());
            destinations = destinations.with_child(muted_label(&s, format!("{action} · {url}")));
        }
        if e.scopes.is_empty() {
            if let Err(detail) = sinomo_lm::vault::provider_connection_scopes(&e.target) {
                body = body.with_child(muted_label(&s, detail));
            }
        } else {
            body = body
                .with_child(primary_label(
                    &s,
                    format!(
                        "Allow Sinomo’s model service and provider tools on this device to use {}",
                        capabilities.into_iter().collect::<Vec<_>>().join(", ")
                    ),
                ))
                .with_child(onboarding_disclosure(
                    &r,
                    "Exact destinations",
                    destinations,
                ));
        }
        if e.requires_passphrase {
            let state = s.clone();
            body = body.with_child(
                PasswordInput::new("provider-credential-passphrase")
                    .value(e.passphrase.to_string())
                    .placeholder("Local vault passphrase")
                    .theme_when(clone_reader(&r))
                    .on_change(move |v| {
                        if let Some(e) = &mut state.settings_mut().provider_editor {
                            e.passphrase = Zeroizing::new(v)
                        }
                    }),
            );
        }
        let device = e.mode == Mode::SignIn && e.login.is_none();
        let target = e.target.clone();
        let state = s.clone();
        let confirm = sui::Button::new(if device && e.target.provider == "codex" {
            "Get Codex device code"
        } else if device {
            "Start sign-in"
        } else {
            "Connect credential"
        })
        .appearance(sui::ButtonAppearance::Filled)
        .tone(SemanticTone::Accent)
        .theme_when(clone_reader(&r))
        .on_press(move || {
            if !device {
                return run(&state);
            }
            let waker = state.borrow().waker.clone();
            let mut st = state.settings_mut();
            let Some(e) = &mut st.provider_editor else {
                return;
            };
            if e.requires_passphrase && e.passphrase.is_empty() {
                e.error = Some("Enter the local vault passphrase.".into());
                st.provider_editor_epoch = st.provider_editor_epoch.wrapping_add(1);
                return;
            }
            let pass = SecretValue::new(std::mem::take(&mut *e.passphrase));
            st.provider_editor_epoch = st.provider_editor_epoch.wrapping_add(1);
            st.begin_device_login(target.clone(), pass, waker);
        });
        let state = s.clone();
        WidgetPod::new(
            body.with_child(
                Flex::horizontal()
                    .wrap(FlexWrap::Wrap)
                    .gap(8.0)
                    .with_child(
                        sui::Button::new("Cancel")
                            .theme_when(clone_reader(&r))
                            .on_press(move || {
                                if adding {
                                    state.settings_mut().close_provider_add()
                                } else {
                                    state.settings_mut().close_provider_editor()
                                }
                            }),
                    )
                    .with_child(confirm),
            ),
        )
    })
}
fn section_label(s: &Shared, title: String) -> Label {
    let theme = s.clone();
    primary_label(s, title).text_style_when(move || {
        let mut style = body_text_style(&theme, TextSize::Lg);
        style.weight = FontWeight::SEMIBOLD;
        style
    })
}
pub(super) fn access_row(
    shared: &Shared,
    reader: &ThemeReader,
    card: Signal<ProviderCardStructure>,
) -> impl Widget + use<> {
    let s = shared.clone();
    let r = reader.clone();
    RebuildOnChange::key_from(
        card.select_named("account access on this device", |c| {
            (
                c.form.provider.clone(),
                c.form.account.clone(),
                c.form.credential_ref.clone(),
                c.form.chat_access.clone(),
                c.form.enabled,
                c.owner_name.clone(),
                c.requester_name.clone(),
                c.requester_id.clone(),
            )
        }),
        move |(
            provider,
            account,
            reference,
            access,
            enabled,
            owner_name,
            requester_name,
            requester_id,
        )| {
            use sinomo_runtime::api::vault::provider::ChatAccess;
            if reference.is_none() {
                return WidgetPod::new(SizedBox::new());
            }
            let row = match access {
                Some(ChatAccess::Authorized) if *enabled => {
                    let s = s.clone();
                    let provider = provider.clone();
                    let account = account.clone();
                    let reference = reference.clone();
                    let button = sui::Button::new("Use this account")
                        .theme_when(clone_reader(&r))
                        .on_press(move || {
                            let scope = s
                                .settings()
                                .provider_forms
                                .iter()
                                .find(|f| {
                                    f.provider == provider
                                        && f.account == account
                                        && f.credential_ref == reference
                                        && f.enabled
                                        && f.chat_access == Some(ChatAccess::Authorized)
                                })
                                .and_then(crate::backend::config::chat_scope);
                            if let Some(scope) = scope {
                                queue_settings_operation(
                                    &s,
                                    SettingsOperationScope::Providers,
                                    SettingsOperation::UseProviderAccount {
                                        provider: provider.clone(),
                                        account: account.clone(),
                                        scope,
                                    },
                                );
                            }
                        });
                    SettingRow::new("Device access").control(button)
                }
                Some(ChatAccess::Authorized) => {
                    SettingRow::new("Device access").help("Enable this account to use it in chat.")
                }
                Some(ChatAccess::NeedsAccess { owner }) => {
                    let owner_id = owner.as_ref().map(|id| id.as_str()).unwrap_or("Unknown");
                    let title = SettingRow::new("This device needs access")
                        .help(format!(
                            "On {owner_name}, grant {requester_name} access to {} · {account}.",
                            provider_display_name(provider)
                        ))
                        .build(&s);
                    let detail = format!(
                        "On the owner device ({owner_id}), open Settings → Providers → Manage sharing for whole-cluster access. To approve only device {requester_id}, open Settings → Credentials, select {provider} · {account}, then Access → Grant use. Choose Model service and Chat."
                    );
                    return WidgetPod::new(FieldGroup::new().gap(4.).with_child(title).with_child(
                        onboarding_disclosure(&r, "Grant details", muted_label(&s, detail)),
                    ));
                }
                Some(ChatAccess::Missing) => SettingRow::new("Credential removed")
                    .help("Reconnect this account to replace its missing credential."),
                Some(ChatAccess::Unavailable) => SettingRow::new("Access unavailable").help(
                    "Check cluster connectivity and unlock an approved holder to verify access.",
                ),
                None => SettingRow::new("Checking device access"),
            };
            WidgetPod::new(row.build(&s))
        },
    )
}

pub(super) fn buttons(s: &Shared, r: &ThemeReader, index: usize, form: &ProviderForm) -> Flex {
    let st = s.clone();
    let mode = if form.uses_device_login || form.provider == "claude" {
        Mode::SignIn
    } else {
        Mode::NewKey
    };
    let label = if form.uses_device_login || form.provider == "claude" {
        "Sign in or reconnect"
    } else {
        "Enter a new API key"
    };
    let button = |text: &str| sui::Button::new(text.to_owned()).theme_when(clone_reader(r));
    let mut row = Flex::horizontal().wrap(FlexWrap::Wrap).gap(8.0);
    if form.credential_ref.is_none()
        || matches!(
            form.chat_access,
            Some(vault::provider::ChatAccess::Authorized | vault::provider::ChatAccess::Missing)
        )
    {
        row = row.with_child(
            button(label).on_press(move || st.settings_mut().edit_credential(index, mode)),
        );
    }
    if form.credential_ref.is_some()
        && form.binding_status != Some(vault::provider::BindingStatus::Missing)
    {
        let link = s.clone();
        row = row.with_child(
            button("Manage in Credentials")
                .on_press(move || link.settings_mut().manage_linked_item(index)),
        );
    }
    row
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::AppState;

    #[test]
    fn shared_account_access_controls_follow_the_exact_grant() -> sui::Result<()> {
        use vault::provider::ChatAccess;
        let tmp = tempfile::tempdir().unwrap();
        let shared = Shared::new(AppState::ready(Backend::local_fallback_for_data_dir(
            SinomoDataDir::new(tmp.path()),
        )));
        shared.set_active_tab(Tab::Settings);
        let reference = ItemRef {
            item: sinomo_runtime::core::Id::generate(),
            owner_key: [5; 32],
        };
        let owner = sinomo_runtime::core::Id::generate();
        let scope = {
            let config = shared.settings().config.clone();
            add_provider_account(
                config.as_ref(),
                "openai",
                "shared",
                &reference.encode(),
                "gpt-5",
                "",
            )
            .unwrap();
            let mut st = shared.settings_mut();
            st.provider_forms = crate::backend::config::provider_forms(config.as_ref());
            st.module_snapshot
                .nodes
                .push(crate::backend::modules::ModuleConfigNodeSummary {
                    node_id: owner.to_string(),
                    display_name: "Desk".into(),
                    availability: "online".into(),
                    local: false,
                });
            st.open_used_account("openai", "shared");
            crate::backend::config::provider_chat_scopes(&st.provider_forms)
                .pop()
                .unwrap()
        };
        let update = |access| {
            crate::backend::config::apply_provider_access(
                &mut shared.settings_mut().provider_forms,
                &vec![(scope.clone(), access)],
            )
        };
        update(ChatAccess::NeedsAccess {
            owner: Some(owner.clone()),
        });
        let reader: ThemeReader = {
            let s = shared.clone();
            Rc::new(move || settings_control_theme(&s, ControlSize::Small))
        };
        let runtime = sui::Application::new()
            .window(
                sui::WindowBuilder::new()
                    .initial_size(Size::new(1280., 2400.))
                    .root(section_providers(&shared, &reader)),
            )
            .build()?;
        let app = sui_testing::TestApp::from_runtime(runtime)?;
        let window = app.main_window()?;
        let button = |name: &str| {
            window
                .get_by_role(sui::SemanticsRole::Button)
                .with_name(name)
        };
        assert!(window.get_by_text("This device needs access").count()? > 0);
        assert!(!window.snapshot()?.accessibility.nodes.iter().any(|n| {
            n.name
                .as_deref()
                .is_some_and(|s| s.contains(owner.as_str()))
        }));
        assert!(window.snapshot()?.accessibility.nodes.iter().any(|n| {
            n.name
                .as_deref()
                .is_some_and(|s| s.contains("On Desk, grant"))
        }));
        assert_eq!(button("Test connection").count()?, 0);
        button("Grant details").click()?;
        assert!(window.snapshot()?.accessibility.nodes.iter().any(|n| {
            n.name
                .as_deref()
                .is_some_and(|s| s.contains(owner.as_str()) && s.contains("Grant use"))
        }));
        assert_eq!(button("Use this account").count()?, 0);
        assert_eq!(button("Enter a new API key").count()?, 0);

        let providers =
            crate::backend::config::cluster_provider_summaries(shared.settings().config.as_ref());
        shared.chat_mut().refresh_providers(providers);
        update(ChatAccess::Authorized);
        app.run_until_idle()?;
        let (request_tx, requests) = mpsc::channel();
        let (replies, result_rx) = mpsc::channel();
        {
            let mut st = shared.settings_mut();
            st.provider_refresh_needed = false;
            st.slow_operation_tx = Some(request_tx.clone());
            st.operation_lane = Some(SettingsOperationLane {
                tx: request_tx,
                rx: result_rx,
            });
        }
        button("Use this account").click()?;
        assert_eq!(shared.active_tab(), Tab::Settings);
        let request = requests
            .try_recv()
            .expect("account selection requested a fresh check");
        let SettingsOperation::UseProviderAccount {
            provider,
            account,
            scope: requested,
        } = request.operation
        else {
            panic!("unexpected operation")
        };
        assert_eq!(requested, scope);
        let mut success = provider_operation_success(
            &request.backend,
            ProviderOperationEffect::UseInChat { provider, account },
        )
        .unwrap();
        crate::backend::config::apply_provider_access(
            &mut success.forms,
            &vec![(scope, ChatAccess::Authorized)],
        );
        replies
            .send(SettingsOperationResult {
                node_epoch: None,
                request_id: request.request_id,
                scope: request.scope,
                draft_generation: request.draft_generation,
                payload: SettingsOperationPayload::Providers(Ok(success)),
            })
            .unwrap_or_else(|_| panic!("account selection receiver closed"));
        pump_background_operations(&shared);
        assert_eq!(shared.active_tab(), Tab::Sinomo);
        let chat = shared.chat();
        assert_eq!(chat.providers[chat.provider_idx].account, "shared");
        Ok(())
    }

    #[test]
    fn provider_picker_opens_codex_device_and_claude_account_sign_in() -> sui::Result<()> {
        let temp = tempfile::tempdir().unwrap();
        let shared = Shared::new(AppState::ready(Backend::local_fallback_for_data_dir(
            SinomoDataDir::new(temp.path()),
        )));
        shared.set_active_tab(Tab::Settings);
        shared.settings_mut().open_provider_add();
        let reader: ThemeReader = {
            let s = shared.clone();
            Rc::new(move || settings_control_theme(&s, ControlSize::Small))
        };
        let runtime = sui::Application::new()
            .window(
                sui::WindowBuilder::new()
                    .initial_size(Size::new(520., 820.))
                    .root(section_providers(&shared, &reader)),
            )
            .build()?;
        let app = sui_testing::TestApp::from_runtime(runtime)?;
        let window = app.main_window()?;
        window
            .root()
            .dispatch_event(sui::Event::Window(sui::WindowEvent::Resized(Size::new(
                520., 820.,
            ))))?;
        app.run_until_idle()?;
        let button = |name: &str| {
            window
                .get_by_role(sui::SemanticsRole::Button)
                .with_name(name)
        };
        let choose = |name: &str| -> sui::Result<()> {
            if shared.settings().provider_add_provider_index.is_some() {
                button("Choose provider").click()?;
            }
            window
                .get_by_role(sui::SemanticsRole::Button)
                .with_name(name)
                .click()
        };

        choose("Qwen")?;
        let base = window
            .get_by_role(sui::SemanticsRole::TextInput)
            .with_name("qwen-workspace-endpoint");
        base.expect()
            .to_have_value(sinomo_lm::vault::QWEN_SINGAPORE_BASE)?;
        base.fill("https://work.cn-beijing.maas.aliyuncs.com/compatible-mode/v1")?;
        assert!(
            shared
                .settings()
                .provider_editor
                .as_ref()
                .unwrap()
                .scopes
                .iter()
                .all(|(_, url)| url.starts_with("https://work.cn-beijing.maas.aliyuncs.com/"))
        );
        choose("OpenRouter")?;
        let routes = window
            .get_by_role(sui::SemanticsRole::TextInput)
            .with_name("openrouter-upstreams");
        routes.fill("anthropic,google-vertex")?;
        assert_eq!(
            shared
                .settings()
                .provider_editor
                .as_ref()
                .unwrap()
                .target
                .openrouter_upstreams,
            "anthropic,google-vertex"
        );
        choose("Z.ai")?;
        assert!(
            shared
                .settings()
                .provider_editor
                .as_ref()
                .unwrap()
                .scopes
                .iter()
                .all(|(_, url)| url.starts_with("https://api.z.ai/api/paas/v4/"))
        );
        choose("Codex")?;
        button("Get Codex device code").expect().to_be_visible()?;
        assert_eq!(
            window
                .get_by_role(sui::SemanticsRole::TextInput)
                .with_name("provider-private-key")
                .count()?,
            0
        );
        button("Get Codex device code").click()?;
        {
            let mut st = shared.settings_mut();
            let login = st.device_login.as_mut().expect("device login started");
            assert_eq!((&*login.provider, &*login.account), ("codex", ""));
            // Deliver a synthetic provider reply through the real event pump.
            let (tx, rx) = mpsc::channel();
            login.rx = rx;
            tx.send(DeviceLoginEvent::Prompt {
                verification_uri: "https://example.test/device".into(),
                user_code: "ABCD-1234".into(),
            })
            .unwrap();
            assert!(st.pump_device_login());
        }
        app.run_until_idle()?;
        button("Copy pairing code").expect().to_be_visible()?;
        window
            .get_by_role(sui::SemanticsRole::Link)
            .with_name("Open sign-in page")
            .expect()
            .to_be_visible()?;

        choose("Claude")?;
        window
            .get_by_role(sui::SemanticsRole::Link)
            .with_name("Open Claude sign-in")
            .expect()
            .to_be_visible()?;
        window
            .get_by_role(sui::SemanticsRole::TextInput)
            .with_name("provider-private-key")
            .expect()
            .to_be_visible()?;
        assert!(
            shared
                .settings()
                .provider_editor
                .as_ref()
                .unwrap()
                .login
                .is_some()
        );
        button("Connect credential").click()?;
        window
            .get_by_text("Enter the authorization code from Claude.")
            .expect()
            .to_be_visible()?;

        // A retained default account without a binding must still be able to sign in.
        let config = shared.settings().config.clone();
        add_provider_account(config.as_ref(), "claude", "default", "", "", "").unwrap();
        {
            let mut st = shared.settings_mut();
            st.provider_forms = crate::backend::config::provider_forms(config.as_ref());
            st.open_provider_add();
        }
        app.run_until_idle()?;
        choose("Claude")?;
        // An existing account is visible alongside the direct new sign-in.
        window
            .get_by_role(sui::SemanticsRole::Link)
            .with_name("Open Claude sign-in")
            .expect()
            .to_be_visible()?;
        assert!(
            shared
                .settings()
                .provider_editor
                .as_ref()
                .unwrap()
                .target
                .account
                .is_empty()
        );
        assert!(
            shared
                .settings()
                .provider_editor
                .as_ref()
                .unwrap()
                .target
                .model
                .is_none()
        );
        button("Sign in to this account").click()?;
        window
            .get_by_role(sui::SemanticsRole::Link)
            .with_name("Open Claude sign-in")
            .expect()
            .to_be_visible()?;
        assert!(matches!(
            shared
                .settings()
                .provider_editor
                .as_ref()
                .unwrap()
                .target
                .expected,
            AccountExpectation::Existing { reference: None }
        ));
        Ok(())
    }

    #[test]
    fn fresh_provider_setup_accepts_a_key_with_remote_management_enabled() -> sui::Result<()> {
        let temp = tempfile::tempdir().unwrap();
        let backend = Backend::local_fallback_for_data_dir(SinomoDataDir::new(temp.path()));
        backend
            .set_local_remote_management_permission(true)
            .unwrap();
        let shared = Shared::new(AppState::ready(backend));
        shared.borrow_mut().active_tab = Tab::Settings;
        shared.settings_mut().open_provider_add();
        let reader: ThemeReader = {
            let s = shared.clone();
            Rc::new(move || settings_control_theme(&s, ControlSize::Small))
        };
        let runtime = sui::Application::new()
            .window(
                sui::WindowBuilder::new()
                    .initial_size(Size::new(950., 900.))
                    .root(section_providers(&shared, &reader)),
            )
            .build()?;
        let app = sui_testing::TestApp::from_runtime(runtime)?;
        let window = app.main_window()?;
        let button = |name: &str| {
            window
                .get_by_role(sui::SemanticsRole::Button)
                .with_name(name)
        };
        window
            .get_by_role(sui::SemanticsRole::Button)
            .with_name("Anthropic")
            .click()?;
        button("Choose provider").expect().to_be_visible()?;
        window
            .get_by_role(sui::SemanticsRole::TextInput)
            .with_name("provider-add-model")
            .expect()
            .to_be_hidden()?;
        button("Advanced").click()?;
        window
            .get_by_role(sui::SemanticsRole::TextInput)
            .with_name("provider-add-model")
            .expect()
            .to_be_visible()?;
        button("Advanced").click()?;
        button("Exact destinations").click()?;
        button("Exact destinations").click()?;
        window
            .get_by_role(sui::SemanticsRole::TextInput)
            .with_name("provider-private-key")
            .expect()
            .to_be_visible()?;
        button("Connect credential").click()?;
        window
            .get_by_text("Enter an API key.")
            .expect()
            .to_be_visible()?;
        button("Cancel").click()?;
        assert_eq!(button("Choose saved credential").count()?, 0);
        assert!(shared.settings().provider_editor.is_none());
        Ok(())
    }
}

use super::*;
use super::library::{DurationChoice, Scope};
use sinomo_runtime::api::{
    app::chat::{ChatHistoryChannel, ChatHistoryParticipant},
    vault::{GrantNode, LibraryKind, records::GrantLifetime},
};
use crate::state::AppState;

fn fixture() -> (Library, ItemRef) {
    let local = Id::generate();
    let caller = Id::generate();
    let reference = ItemRef {
        item: Id::generate(),
        owner_key: [7; 32],
    };
    let item = ItemSummary {
        provider_accounts: Vec::new(),
        reveal_nodes: vec![],
        publication_pending: false,
        label: "Work billing".into(),
        kind: LibraryKind::Login {
            endpoint: "https://billing.example.test/status".into(),
        },
        revision: 3,
        reference: reference.clone(),
        owned_here: true,
        module_workload: None,
        holders: vec![local.clone()],
        grants: vec![],
        unavailable_once: Default::default(),
    };
    let note = ItemSummary {
        reference: ItemRef {
            item: Id::generate(),
            owner_key: [7; 32],
        },
        kind: LibraryKind::Note,
        label: "Travel notes".into(),
        ..item.clone()
    };
    let nodes = [
        (&local, "Cedar", "holder-key"),
        (&caller, "Birch", "caller-key"),
    ]
    .map(|(node, name, key)| GrantNode {
        node: node.clone(),
        name: name.into(),
        member_key: key.into(),
    });
    (
        Library {
            local,
            items: vec![item, note],
            nodes: nodes.into(),
            unlocked: false,
            accounts: Default::default(),
            provider_warning: false,
        },
        reference,
    )
}
#[test]
fn provider_sharing_offers_one_approval_for_two_owned_accounts() -> sui::Result<()> {
    let (mut lib, first) = fixture();
    let second = lib.items[1].reference.clone();
    for item in &mut lib.items {
        item.kind = LibraryKind::Secret;
    }
    let remote = ItemRef {
        item: Id::generate(),
        owner_key: [9; 32],
    };
    lib.items.push(ItemSummary {
        reference: remote.clone(),
        owned_here: false,
        provider_accounts: vec!["openai · remote".into()],
        ..lib.items[0].clone()
    });
    lib.bind_accounts(
        serde_json::from_value(serde_json::json!({"accounts":[
            {"provider":"openai","account":"work","credential_ref":first.encode()},
            {"provider":"openai","account":"work-alias","credential_ref":first.encode()},
            {"provider":"openrouter","account":"personal","credential_ref":second.encode()},
            {"provider":"openai","account":"remote","credential_ref":remote.encode()}
        ]}))
        .unwrap(),
    );
    for item in &mut lib.items {
        let scopes = &lib.accounts[&item.reference.encode()].scopes;
        item.grants = sinomo_runtime::api::vault::provider_use_grants(
            &lib.local,
            "test member key",
            scopes.iter().map(|s| (s.op.clone(), s.dest.clone())),
        )
        .into_iter()
        .collect();
    }
    let shared = Shared::new(AppState::ready(Backend::local_fallback()));
    shared.borrow_mut().active_tab = Tab::Settings;
    {
        let mut st = shared.settings_mut();
        st.open(SettingsSection::Credentials);
        let form = &mut st.credentials;
        form.requires_passphrase = true;
        form.pending = Some(Action::OpenSharing);
        form.complete(Ok(Output::Library(lib)));
    }
    let reader: ThemeReader = {
        let state = shared.clone();
        Rc::new(move || settings_control_theme(&state, ControlSize::Small))
    };
    let runtime = sui::Application::new()
        .window(
            sui::WindowBuilder::new()
                .initial_size(Size::new(960., 900.))
                .root(view::section(&shared, &reader)),
        )
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    let window = app.main_window()?;
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Share all with cluster")
        .click()?;
    window
        .get_by_text("Enter your local vault passphrase.")
        .expect()
        .to_be_visible()?;
    let state = shared.settings();
    let changes = sharing::changes(&state.credentials).unwrap();
    assert_eq!(changes.len(), 2);
    for (_, cmd) in changes {
        let OperatorCommand::Edit {
            reference,
            change: ItemEdit::SetProviderSharing { revision, scopes },
        } = cmd
        else {
            panic!("expected a reviewed provider sharing edit")
        };
        assert!(reference == first || reference == second);
        assert_eq!(revision, 3);
        assert_eq!(scopes.len(), 2);
        assert!(scopes.iter().any(|(op, _)| op.ends_with(".chat")));
        assert!(scopes.iter().any(|(op, _)| op.ends_with(".models")));
    }
    Ok(())
}

#[test]
fn credential_library_reviews_the_exact_scope_and_defaults_to_one_use() {
    let (lib, reference) = fixture();
    let item = lib.item(&reference).unwrap();
    let agent = Id::generate();
    let session = Id::generate();
    let mut channel = ChatHistoryChannel {
        id: Id::generate().to_string(),
        title: "Accounts".into(),
        ..Default::default()
    };
    let conversation = channel.id.clone();
    channel.participants.push(ChatHistoryParticipant {
        agent_name: "Billing assistant".into(),
        enabled: true,
        participant_id: agent.to_string(),
        agent_session_id: session.to_string(),
        ..Default::default()
    });
    channel.participants.push(ChatHistoryParticipant::default());
    let subjects = Subject::from_channel(channel);
    assert_eq!(subjects.len(), 1);
    let mut draft = Draft {
        subject: Some(subjects[0].clone()),
        agents: subjects,
        conversation: Some(conversation),
        node: Some(lib.nodes[1].node.clone()),
        scope: Some(lib.scopes(item)[0].clone()),
        ..Default::default()
    };
    let once = draft.review(&lib, item).unwrap();
    assert!(matches!(once.grant.lifetime, GrantLifetime::Once(_)));
    assert_eq!(once.grant.source.member().unwrap().1, "caller-key");
    assert!(!item.holders.contains(once.grant.source.member().unwrap().0));
    assert_eq!(once.grant.workload, format!("agent-session/{session}"));
    assert_eq!(
        once.grant.destination,
        "https://billing.example.test/status"
    );
    draft.duration = DurationChoice::Session;
    assert!(matches!(
        draft.review(&lib, item).unwrap().grant.lifetime,
        GrantLifetime::Session
    ));
    draft.duration = DurationChoice::Ongoing;
    assert_eq!(
        draft.review(&lib, item).unwrap().grant.workload,
        format!("agent/{agent}")
    );
    draft.scope = Some(Scope {
        op: "record.invoice.lookup".into(),
        dest: "https://unreviewed.test".into(),
    });
    assert!(draft.review(&lib, item).is_err());
    assert!(lib.scopes(&lib.items[1]).is_empty());
    let mut f = CredentialForm {
        selected: Some(reference.clone()),
        review: Some(once),
        ..Default::default()
    };
    assert!(
        matches!(f.action(Action::ConfirmGrant).unwrap(),OperatorCommand::ReviewGrant{reference:r,revision:3,revoke:false,..} if r==reference)
    );
    f.close();
    assert!(f.action(Action::ConfirmGrant).is_err());
}
#[test]
fn credential_library_field_grants_require_one_known_field_and_an_https_recipient() {
    let (mut lib, reference) = fixture();
    lib.items[0].kind = LibraryKind::Fields {
        names: vec!["customer_id".into()],
    };
    let item = lib.item(&reference).unwrap();
    let mut draft = Draft {
        subject: Some(Subject::services()[0].clone()),
        node: Some(lib.local.clone()),
        scope: Some(lib.scopes(item)[0].clone()),
        ..Default::default()
    };
    for invalid in [
        "",
        "http://example.test/form",
        "https://name:password@example.test/form",
        "https://example.test/#field=other",
    ] {
        draft.endpoint = invalid.into();
        assert!(draft.review(&lib, item).is_err());
    }
    draft.endpoint = "https://example.test/form".into();
    assert_eq!(
        draft.review(&lib, item).unwrap().grant.destination,
        "https://example.test/form#field=customer_id"
    );
    draft.duration = DurationChoice::Session;
    assert!(draft.review(&lib, item).is_err());
    draft.duration = DurationChoice::Once;
    lib.items[0].owned_here = false;
    assert!(draft.review(&lib, &lib.items[0]).is_err());
}
#[test]
fn credential_library_discards_late_replies_and_an_empty_refresh_clears_selection() {
    let (lib, r) = fixture();
    let mut f = CredentialForm::default();
    f.install(lib, Some(r));
    f.pending = Some(Action::Reveal);
    f.close();
    f.complete(Ok(Output::Managed {
        reply: OperatorReply {
            revealed: Some(SecretValue::new("synthetic-private".into())),
            ..Default::default()
        },
        refreshed: None,
    }));
    assert!(f.revealed.is_none() && f.library.is_none());
    let (mut lib, r) = fixture();
    lib.items.clear();
    f.pending = Some(Action::List);
    f.selected = Some(r);
    f.complete(Ok(Output::Library(lib)));
    assert!(f.selected.is_none() && f.library.unwrap().items.is_empty());
}
fn library_screen(wide: bool) -> sui::Result<()> {
    let backend = Backend::local_fallback();
    let shared = Shared::new(AppState::ready(backend));
    let (mut lib, _) = fixture();
    let n = lib.nodes[1].clone();
    lib.items[0].grants.push(UseGrant {
        source: sinomo_runtime::api::vault::GrantSource::node(n.node, n.member_key),
        workload: format!("component/{}", sinomo_runtime::api::vault::MODEL_HOST),
        operation: "record.invoice.lookup".into(),
        destination: "https://billing.example.test/status".into(),
        lifetime: GrantLifetime::Ongoing,
    });

    for (label, kind) in [
        (
            "Billing profile",
            LibraryKind::Fields {
                names: vec!["customer_id".into()],
            },
        ),
        (
            "OpenAI · Work",
            LibraryKind::Subscription {
                provider: "openai".into(),
            },
        ),
    ] {
        lib.items.push(ItemSummary {
            label: label.into(),
            kind,
            reference: ItemRef {
                item: Id::generate(),
                owner_key: [7; 32],
            },
            ..lib.items[1].clone()
        });
    }
    shared.borrow_mut().active_tab = Tab::Settings;
    {
        let mut settings = shared.settings_mut();
        settings.open(SettingsSection::Credentials);
        settings.credentials.requires_passphrase = true;
        settings.credentials.install(lib, None);
    }
    let theme: ThemeReader = {
        let s = shared.clone();
        Rc::new(move || settings_control_theme(&s, ControlSize::Small))
    };
    let viewport = Size::new(if wide { 1000.0 } else { 400.0 }, 840.0);
    let runtime = sui::Application::new()
        .icon_set(sui_tabler::TablerIconSet)
        .window(
            sui::WindowBuilder::new()
                .title("Credential library")
                .initial_size(viewport)
                .root(
                    Surface::window(WidgetPadding::new(
                        sui::Insets::all(12.0),
                        view::section(&shared, &theme),
                    ))
                    .fill()
                    .theme_when(clone_reader(&theme)),
                ),
        )
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    let window = app.main_window()?;
    app.run_until_idle()?;
    window
        .root()
        .dispatch_event(Event::Window(sui::WindowEvent::Resized(viewport)))?;
    app.run_until_idle()?;
    let search = window
        .get_by_role(sui::SemanticsRole::TextInput)
        .with_name("vault-search");
    search.fill("W")?;
    window
        .get_by_role(sui::SemanticsRole::ListItem)
        .with_name("Travel notes · Private note")
        .expect()
        .to_be_hidden()?;
    search.press("Backspace")?;
    window
        .get_by_role(sui::SemanticsRole::ListItem)
        .with_name("Travel notes · Private note")
        .expect()
        .to_be_visible()?;
    window
        .get_by_role(sui::SemanticsRole::ListItem)
        .with_name("Work billing · Login")
        .click()?;
    assert_eq!(
        shared.settings().credentials.item().unwrap().label,
        "Work billing"
    );
    if wide {
        search.expect().to_be_visible()?;
    } else {
        search.expect().to_be_hidden()?;
    }
    if let Some(dir) = std::env::var_os("SINOMO_APP_SHOTS") {
        let path = std::path::PathBuf::from(dir).join(if wide {
            "vault-library-wide.png"
        } else {
            "vault-library-compact.png"
        });
        window
            .capture_screenshot()?
            .write_png(path)
            .expect("write synthetic library capture");
    }
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Grant use")
        .click()?;
    window
        .get_by_role(sui::SemanticsRole::ComboBox)
        .with_name("vault-grant-node")
        .expect()
        .to_be_visible()?;
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Review grant")
        .click()?;
    window
        .get_by_text("Choose a requesting node.")
        .expect()
        .to_be_visible()?;
    assert!(shared.settings().credentials.review.is_none());
    for name in ["vault-grant-node", "vault-workload"] {
        let input = window
            .get_by_role(sui::SemanticsRole::ComboBox)
            .with_name(name);
        input.click()?;
        input.press("End")?;
    }
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Review grant")
        .click()?;
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Approve grant")
        .expect()
        .to_be_visible()?;
    let secrets = window
        .get_by_role(sui::SemanticsRole::TextInput)
        .with_name("vault-passphrase");
    secrets.expect().to_be_visible()?;
    assert!(matches!(
        shared
            .settings()
            .credentials
            .review
            .as_ref()
            .unwrap()
            .grant
            .lifetime,
        GrantLifetime::Once(_)
    ));
    if let Some(dir) = std::env::var_os("SINOMO_APP_SHOTS") {
        window
            .capture_screenshot()?
            .write_png(std::path::PathBuf::from(dir).join(if wide {
                "vault-review-wide.png"
            } else {
                "vault-review-compact.png"
            }))
            .expect("write synthetic review capture");
    }
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Approve grant")
        .click()?;
    window
        .get_by_text("Enter your local vault passphrase.")
        .expect()
        .to_be_visible()?;

    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Cancel")
        .click()?;

    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Cancel")
        .click()?;
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Close library")
        .click()?;
    search.expect().to_be_hidden()?;
    assert!(shared.settings().credentials.library.is_none());
    Ok(())
}
#[test]
fn credential_library_compact_drill_down() -> sui::Result<()> {
    library_screen(false)
}
#[test]
fn credential_library_wide_list_and_detail() -> sui::Result<()> {
    library_screen(true)
}

#[test]
fn credentials_allow_remote_management_changes_and_clear_on_exit() -> sui::Result<()> {
    use sinomo_runtime::node::LocalNodePermissionStore;
    let backend = Backend::local_fallback();
    let store = LocalNodePermissionStore::new(backend.data_dir.root());
    let shared = Shared::new(AppState::ready(backend));
    shared.borrow_mut().active_tab = Tab::Settings;
    shared.settings_mut().open(SettingsSection::Credentials);
    let (lib, r) = fixture();
    shared.settings_mut().credentials.install(lib, Some(r));
    let runtime = sui::Application::new()
        .window(sui::WindowBuilder::new().root(super::super::view(shared.clone())))
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    app.run_until_idle()?;
    let mut policy = store.load().unwrap();
    policy.set_remote_management_enabled(true);
    store
        .save(&policy)
        .expect("enable remote management with Credentials open");
    shared.settings_mut().open(SettingsSection::Appearance);
    app.run_until_idle()?;
    assert!(shared.settings().credentials.library.is_none());
    shared.settings_mut().open(SettingsSection::Credentials);
    app.run_until_idle()?;
    assert!(store.remote_management_enabled());
    assert!(shared.settings().credentials.library.is_none());
    assert!(matches!(
        management(&mut shared.settings_mut().credentials, Action::List),
        Ok(Management::Browse)
    ));
    Ok(())
}

#[test]
fn credential_library_uses_the_linked_provider_account_for_its_action_choices() {
    let (mut lib, r) = fixture();
    lib.items[0].kind = LibraryKind::Secret;
    let config=serde_json::from_value(serde_json::json!({"accounts":[
        {"provider":"openai","account":"finance","credential_ref":r.encode(),"api_base_url":"https://models.example.test/v1"}
    ]})).unwrap();
    lib.bind_accounts(config);
    let item = lib.item(&r).unwrap();
    assert_eq!(lib.kind(item), "Secret");
    assert_eq!(
        lib.accounts[&r.encode()].links,
        [("openai".into(), "finance".into())]
    );
    assert!(lib.matches(item, "finance"));
    assert!(
        lib.scopes(item)
            .iter()
            .any(|s| s.op == "provider.openai.models"
                && s.dest == "https://models.example.test/v1/models")
    );
    assert!(
        !lib.scopes(item)
            .iter()
            .any(|s| s.op == "provider.deepseek.chat")
    );
}

#[test]
fn credential_library_review_fits_inside_the_settings_window_at_both_widths() -> sui::Result<()> {
    let shared = Shared::new(AppState::ready(Backend::local_fallback()));
    shared.borrow_mut().active_tab = Tab::Settings;
    shared.borrow_mut().theme_mode = AppThemeMode::Light;
    let (library, reference) = fixture();
    let item = library.item(&reference).unwrap();
    let draft = Draft {
        node: Some(library.nodes[1].node.clone()),
        subject: Some(Subject::services()[0].clone()),
        scope: Some(library.scopes(item)[0].clone()),
        ..Default::default()
    };
    let review = draft.review(&library, item).unwrap();
    let destination = review.grant.destination.clone();
    {
        let mut settings = shared.settings_mut();
        settings.open(SettingsSection::Credentials);
        settings.credentials.requires_passphrase = true;
        settings.credentials.install(library, Some(reference));
        settings.credentials.review = Some(review);
    }

    let theme = shared.clone();
    let runtime = sui::Application::new()
        .icon_set(sui_tabler::TablerIconSet)
        .window(
            sui::WindowBuilder::new().root(
                Surface::window(super::super::view(shared))
                    .theme_when(move || theme.theme())
                    .fill(),
            ),
        )
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    let window = app.main_window()?;
    for (width, file) in [
        (1280.0, "vault-settings-wide-light.png"),
        (360.0, "vault-settings-compact-light.png"),
    ] {
        window
            .root()
            .dispatch_event(Event::Window(sui::WindowEvent::Resized(Size::new(
                width, 840.0,
            ))))?;
        app.run_until_idle()?;
        let search = window
            .get_by_role(SemanticsRole::TextInput)
            .with_name("vault-search");
        if width > 1000.0 {
            search.expect().to_be_visible()?;
        } else {
            search.expect().to_be_hidden()?;
        }
        let snapshot = window.snapshot()?;
        let bounds = |role, name: &str| {
            snapshot
                .accessibility
                .nodes
                .iter()
                .find(|n| !n.state.hidden && n.role == role && n.name.as_deref() == Some(name))
                .unwrap_or_else(|| panic!("missing {name} at {width}"))
                .bounds
        };
        let address = bounds(SemanticsRole::Text, &destination);
        let auth = bounds(SemanticsRole::TextInput, "vault-passphrase");
        let approve = bounds(SemanticsRole::Button, "Approve grant");
        assert!(
            address.width() >= 170.0 && address.x() + address.width() <= width + 1.0,
            "destination at {width}: {address:?}"
        );
        assert!(
            auth.y() >= address.y() + address.height() && approve.y() >= auth.y() + auth.height()
        );
        assert!(approve.width() > 20.0 && approve.x() + approve.width() <= width + 1.0);
        if let Some(dir) = std::env::var_os("SINOMO_APP_SHOTS") {
            window
                .capture_screenshot()?
                .write_png(std::path::PathBuf::from(dir).join(file))
                .expect("write synthetic Settings capture");
        }
    }
    Ok(())
}

#[test]
fn provider_item_link_opens_the_exact_item_and_returns_to_its_account() {
    let backend = Backend::local_fallback();
    let (mut lib, r) = fixture();
    lib.items[0].kind = LibraryKind::Secret;
    add_provider_account(
        backend.config.as_ref(),
        "openai",
        "work",
        &r.encode(),
        "gpt-5",
        "",
    )
    .unwrap();
    lib.bind_accounts(
        crate::backend::config::load_provider_config(backend.config.as_ref()).unwrap(),
    );
    let mut st = SettingsState::new(&backend);
    st.open(SettingsSection::Providers);
    let index = st
        .provider_forms
        .iter()
        .position(|form| form.account == "work")
        .unwrap();
    st.manage_linked_item(index);
    assert_eq!(st.selected, Some(SettingsSection::Credentials));
    assert!(st.credentials.library.is_none());
    st.credentials.pending = Some(Action::List);
    st.credentials.complete(Err("Incorrect passphrase".into()));
    st.credentials.pending = Some(Action::List);
    st.credentials.complete(Ok(Output::Library(lib)));
    assert_eq!(st.credentials.selected, Some(r.clone()));
    let (provider, account) =
        st.credentials.library.as_ref().unwrap().accounts[&r.encode()].links[0].clone();
    st.open_used_account(&provider, &account);
    assert_eq!(st.selected, Some(SettingsSection::Providers));
    assert_eq!(
        st.provider_detail_expanded,
        [provider_account_key("openai", "work")]
    );
    assert!(st.credentials.library.is_none());
    let scopes = crate::backend::config::provider_chat_scopes(&st.provider_forms).into_iter()
        .filter(|scope| scope.reference == r)
        .map(|scope| (scope, sinomo_runtime::api::vault::provider::ChatAccess::Missing)).collect();
    crate::backend::config::apply_provider_access(&mut st.provider_forms, &scopes);
    let form = &st.provider_forms[index];
    assert_eq!(provider_auth_summary(form), "Reauthentication required");
    assert!(!form.signed_in && form.enabled);
}

#[test]
fn chat_grant_review_matches_only_the_requested_scope_and_reauthenticates() -> sui::Result<()> {
    use sinomo_runtime::api::vault::records::RequestedAccess;
    let (lib, r) = fixture();
    let req = ChatGrantRequest {
        call: Id::generate(),
        conversation: Id::generate(),
        participant: Id::generate(),
        session: Id::generate(),
        node: lib.nodes[1].node.clone(),
        member_key: lib.nodes[1].member_key.clone(),
        scope: RequestedAccess {
            operation: "record.invoice.lookup".into(),
            destination: "https://billing.example.test/status".into(),
            field: None,
        },
    };
    let channel = ChatHistoryChannel {
        id: req.conversation.to_string(),
        title: "Finance".into(),
        participants: vec![ChatHistoryParticipant {
            participant_id: req.participant.to_string(),
            agent_session_id: req.session.to_string(),
            enabled: true,
            agent_name: "Billing assistant".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let subject = chat_request::request_subject(&req, &lib, channel.clone()).unwrap();
    let mut replaced = req.clone();
    replaced.member_key.push('x');
    assert!(chat_request::request_subject(&replaced, &lib, channel.clone()).is_err());
    replaced = req.clone();
    replaced.session = Id::generate();
    assert!(chat_request::request_subject(&replaced, &lib, channel).is_err());
    assert!(chat_request::matches_item(&req, &lib.items[0]));
    assert!(!chat_request::matches_item(&req, &lib.items[1]));
    let mut redirected = req.clone();
    redirected.scope.destination.push_str("/other");
    assert!(!chat_request::matches_item(&redirected, &lib.items[0]));

    let shared = Shared::new(AppState::ready(Backend::local_fallback()));
    shared.borrow_mut().active_tab = Tab::Settings;
    shared.settings_mut().open_chat_grant_review(req.clone());
    shared.settings_mut().credentials.requires_passphrase = true;
    assert!(shared.settings().credentials.library.is_none());
    {
        let mut s = shared.settings_mut();
        s.credentials.pending = Some(Action::List);
        s.credentials
            .complete(Ok(Output::RequestedLibrary(lib, subject)));
    }
    let reader: ThemeReader = {
        let s = shared.clone();
        Rc::new(move || settings_control_theme(&s, ControlSize::Small))
    };
    let runtime = sui::Application::new()
        .window(
            sui::WindowBuilder::new()
                .initial_size(Size::new(940., 840.))
                .root(view::section(&shared, &reader)),
        )
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    let w = app.main_window()?;
    let choose = w
        .get_by_role(sui::SemanticsRole::ComboBox)
        .with_name("vault-request-item");
    choose.click()?;
    choose.press("End")?;
    w.get_by_role(sui::SemanticsRole::Button)
        .with_name("Review grant")
        .click()?;
    {
        let state = shared.settings();
        let review = state.credentials.review.as_ref().unwrap();
        assert_eq!(review.reference, r);
        assert_eq!(review.revision, 3);
        assert!(review.grant.lifetime == GrantLifetime::Once(req.call.clone()));
        assert_eq!(
            review.grant.workload,
            format!("agent-session/{}", req.session)
        );
        assert_eq!(review.grant.source.member().unwrap().0, &req.node);
        assert_eq!(review.grant.source.member().unwrap().1, req.member_key);
        assert_eq!(review.grant.destination, req.scope.destination);
    }
    w.get_by_role(sui::SemanticsRole::Button)
        .with_name("Approve grant")
        .click()?;
    w.get_by_text("Enter your local vault passphrase.")
        .expect()
        .to_be_visible()?;
    assert!(!format!("{:?}", settings_structure_key(&shared)).contains("Work billing"));
    Ok(())
}

#[test]
fn chat_request_without_a_field_requires_a_private_field_choice() {
    use sinomo_runtime::api::vault::records::RequestedAccess;
    let (mut lib, r) = fixture();
    lib.items[0].kind = LibraryKind::Fields {
        names: vec!["customer_id".into(), "tax_id".into()],
    };
    let request = ChatGrantRequest {
        call: Id::generate(),
        conversation: Id::generate(),
        participant: Id::generate(),
        session: Id::generate(),
        node: lib.nodes[0].node.clone(),
        member_key: lib.nodes[0].member_key.clone(),
        scope: RequestedAccess {
            operation: "record.field.submit".into(),
            destination: "https://billing.example.test/submit".into(),
            field: None,
        },
    };
    let subject = Subject {
        label: "Billing".into(),
        principal: format!("agent/{}", request.participant),
        session: Some(request.session.clone()),
    };
    assert!(chat_request::matches_item(&request, &lib.items[0]));
    let mut form = CredentialForm::default();
    form.install(lib, Some(r));
    form.chat_request = Some(request.clone());
    form.chat_subject = Some(subject);
    assert!(form.review_chat_choice().is_err());
    form.chat_field = Some("absent".into());
    assert!(form.review_chat_choice().is_err());
    form.chat_field = Some("tax_id".into());
    form.review_chat_choice().unwrap();
    let grant = &form.review.as_ref().unwrap().grant;
    assert_eq!(
        grant.destination,
        "https://billing.example.test/submit#field=tax_id"
    );
    assert!(grant.lifetime == GrantLifetime::Once(request.call));
}

#[test]
fn private_withdrawal_review_selects_an_exact_permit_without_a_local_item() -> sui::Result<()> {
    use sinomo_runtime::api::vault::withdrawal::{Directory, ManagedGrant};
    let (lib, reference) = fixture();
    let permit = Id::generate();
    let grant = UseGrant {
        workload: "agent/billing".into(),
        lifetime: GrantLifetime::Ongoing,
        source: sinomo_runtime::api::vault::GrantSource::node(lib.local.clone(), "member".into()),
        operation: "record.invoice.lookup".into(),
        destination: "https://billing.example.test/status".into(),
    };
    let directory = Directory {
        undescribed_grants: 0,
        label: "Private withdrawal fixture".into(),
        revision: 4,
        reference: reference.clone(),
        grants: vec![ManagedGrant {
            id: permit.clone(),
            grant,
        }],
        replicas: Default::default(),
        manager: Some(lib.local),
    };
    let shared = Shared::new(AppState::ready(Backend::local_fallback()));
    shared.borrow_mut().active_tab = Tab::Settings;
    {
        let mut st = shared.settings_mut();
        st.open(SettingsSection::Credentials);
        st.credentials.requires_passphrase = true;
        st.credentials.pending = Some(Action::Withdrawals);
        st.credentials.complete(Ok(Output::Managed {
            reply: OperatorReply {
                directories: vec![directory],
                ..Default::default()
            },
            refreshed: None,
        }));
    }
    let reader: ThemeReader = {
        let s = shared.clone();
        Rc::new(move || settings_control_theme(&s, ControlSize::Small))
    };
    let runtime = sui::Application::new()
        .window(
            sui::WindowBuilder::new()
                .initial_size(Size::new(950., 900.))
                .root(view::section(&shared, &reader)),
        )
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    let w = app.main_window()?;
    for name in ["withdraw-item", "withdraw-permit"] {
        let control = w.get_by_role(sui::SemanticsRole::ComboBox).with_name(name);
        control.click()?;
        control.press("End")?;
    }
    w.get_by_role(sui::SemanticsRole::Button)
        .with_name("Confirm withdrawal")
        .click()?;
    w.get_by_text("Enter your local vault passphrase.")
        .expect()
        .to_be_visible()?;
    assert!(
        matches!(shared.settings_mut().credentials.action(Action::Withdraw),Ok(OperatorCommand::WithdrawPermit{reference:r,permit:id}) if r==reference && id==permit)
    );
    assert!(
        !format!("{:?}", settings_structure_key(&shared)).contains("Private withdrawal fixture")
    );
    Ok(())
}

#[test]
fn restore_review_shows_exact_refs_and_discards_approval_on_cancel_or_failure() -> sui::Result<()> {
    use sinomo_runtime::api::vault::{RestorePreview, RestorePreviewItem};
    let shared = Shared::new(AppState::ready(Backend::local_fallback()));
    shared.borrow_mut().active_tab = Tab::Settings;
    let (_, source) = fixture();
    let replacement = ItemRef {
        item: Id::generate(),
        owner_key: [8; 32],
    };
    let preview = RestorePreview {
        node: Id::generate(),
        review: [3; 32],
        items: vec![RestorePreviewItem {
            label: "Private recovery label".into(),
            source: source.clone(),
            replacement: replacement.clone(),
            already_restored: false,
        }],
    };
    let open_review = || {
        let mut st = shared.settings_mut();
        st.open(SettingsSection::Credentials);
        st.credentials.requires_passphrase = true;
        let f = &mut st.credentials;
        f.navigate(Page::Settings, None, Detail::Edit);
        f.approved_node = preview.node.to_string();
        f.backup_path = "/fixture/archive".into();
        f.identity_path = "/fixture/recovery".into();
        assert!(management(f, Action::Restore).is_err());
        f.pending = Some(Action::PreviewRestore);
        f.complete(Ok(Output::Managed {
            reply: OperatorReply {
                restore_preview: Some(preview.clone()),
                ..Default::default()
            },
            refreshed: None,
        }));
    };
    open_review();
    let reader: ThemeReader = {
        let s = shared.clone();
        Rc::new(move || settings_control_theme(&s, ControlSize::Small))
    };
    let runtime = sui::Application::new()
        .window(
            sui::WindowBuilder::new()
                .initial_size(Size::new(600., 850.))
                .root(view::section(&shared, &reader)),
        )
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    let window = app.main_window()?;
    for value in [
        preview.node.to_string(),
        source.encode(),
        replacement.encode(),
        "Private recovery label".into(),
    ] {
        window.get_by_text(&value).expect().to_be_visible()?;
    }
    assert!(!format!("{:?}", settings_structure_key(&shared)).contains("Private recovery label"));
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Approve restore")
        .click()?;
    window
        .get_by_text("Enter your local vault passphrase.")
        .expect()
        .to_be_visible()?;
    assert!(matches!(
        management(&mut shared.settings_mut().credentials, Action::Restore),
        Ok(Management::Restore {
            review: Some(review),
            ..
        }) if review == preview.review
    ));
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Cancel")
        .click()?;
    assert!(shared.settings().credentials.restore_preview.is_none());
    assert!(management(&mut shared.settings_mut().credentials, Action::Restore).is_err());
    open_review();
    {
        let mut st = shared.settings_mut();
        st.credentials.pending = Some(Action::Restore);
        st.credentials.complete(Err("Archive changed".into()));
        assert!(st.credentials.restore_preview.is_none());
    }
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Preview restore")
        .expect()
        .to_be_visible()?;
    let mut completed = preview.clone();
    completed.items[0].already_restored = true;
    {
        let mut st = shared.settings_mut();
        st.credentials.pending = Some(Action::PreviewRestore);
        st.credentials.complete(Ok(Output::Managed {
            reply: OperatorReply {
                restore_preview: Some(completed),
                ..Default::default()
            },
            refreshed: None,
        }));
        assert!(management(&mut st.credentials, Action::Restore).is_err());
    }
    app.run_until_idle()?;
    assert_eq!(
        window
            .get_by_role(sui::SemanticsRole::Button)
            .with_name("Approve restore")
            .count()?,
        0
    );
    window
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Done")
        .expect()
        .to_be_visible()?;
    Ok(())
}

#[test]
fn credential_activity_reconciles_only_the_selected_receipt_from_the_private_surface()
-> sui::Result<()> {
    use sinomo_runtime::api::vault::records::{RecordOutcome, RecordReceipt, ReceiptEvidence};
    let shared = Shared::new(AppState::ready(Backend::local_fallback()));
    let (lib, r) = fixture();
    let id = Id::generate();
    let local = lib.local.clone();
    shared.borrow_mut().active_tab = Tab::Settings;
    {
        let mut st = shared.settings_mut();
        st.open(SettingsSection::Credentials);
        st.credentials.requires_passphrase = true;
        let f = &mut st.credentials;
        f.install(lib, Some(r.clone()));
        f.detail = Detail::Activity;
        assert!(f.action(Action::Reconcile).is_err());
        let event = AuditEvent {
            recipient_receipt: true,
            time: 100,
            reference: r.clone(),
            origin: local.clone(),
            executor: local,
            workload: "component/billing".into(),
            operation: "record.field.submit".into(),
            outcome: "unknown".into(),
            invocation: id.clone(),
        };
        let legacy = AuditEvent {
            recipient_receipt: false,
            invocation: Id::generate(),
            ..event.clone()
        };
        f.activity = Some((vec![event, legacy], vec![]));
    }
    let reader: ThemeReader = {
        let s = shared.clone();
        Rc::new(move || settings_control_theme(&s, ControlSize::Small))
    };
    let runtime = sui::Application::new()
        .window(
            sui::WindowBuilder::new()
                .initial_size(Size::new(950., 1100.))
                .root(view::section(&shared, &reader)),
        )
        .build()?;
    let app = sui_testing::TestApp::from_runtime(runtime)?;
    let w = app.main_window()?;
    let select = w
        .get_by_role(sui::SemanticsRole::Button)
        .with_name("Select receipt");
    assert_eq!(select.count()?, 1);
    select.click()?;
    w.get_by_text(format!("Receipt {id}"))
        .expect()
        .to_be_visible()?;
    let command = shared
        .settings_mut()
        .credentials
        .action(Action::Reconcile)
        .unwrap();
    assert!(
        matches!(command,OperatorCommand::ReconcileRecord{reference,receipt} if reference==r && receipt==id)
    );
    w.get_by_role(sui::SemanticsRole::Button)
        .with_name("Check receipt")
        .click()?;
    w.get_by_text("Enter your local vault passphrase.")
        .expect()
        .to_be_visible()?;
    {
        let mut st = shared.settings_mut();
        let f = &mut st.credentials;
        f.pending = Some(Action::Reconcile);
        f.complete(Ok(Output::Managed {
            reply: OperatorReply {
                record_receipt: Some(RecordReceipt {
                    receipt: id.clone(),
                    evidence: Some(ReceiptEvidence::Recipient),
                    outcome: RecordOutcome::Completed,
                }),
                ..Default::default()
            },
            refreshed: None,
        }));
        assert_eq!(f.activity.as_ref().unwrap().0[0].outcome, "completed");
        assert_eq!(f.activity.as_ref().unwrap().0[1].outcome, "unknown");
        assert!(f.feedback.contains("Confirmed by the recipient"));
    }
    Ok(())
}

#[test]
fn replica_reveal_selects_one_field_and_shell_hides_it_on_blur_and_timeout() -> sui::Result<()> {
    let shared = Shared::new(AppState::ready(Backend::local_fallback()));
    shared.set_active_tab(Tab::Settings);
    let (mut lib, r) = fixture();
    lib.items[0].owned_here = false;
    lib.items[0].reveal_nodes.push(lib.local.clone());
    {
        let mut st = shared.settings_mut();
        st.open(SettingsSection::Credentials);
        st.credentials.requires_passphrase = true;
        st.credentials.install(lib, Some(r.clone()));
        st.credentials.detail = Detail::Edit;
        st.credentials.reveal_field = Some("password".into());
        assert!(
            matches!(st.credentials.action(Action::Reveal),Ok(OperatorCommand::RevealField{reference,field}) if reference==r && field=="password")
        );
    }
    let show = || {
        let mut st = shared.settings_mut();
        st.credentials.pending = Some(Action::Reveal);
        st.credentials.complete(Ok(Output::Managed {
            reply: OperatorReply {
                revealed: Some(SecretValue::new("synthetic-display-only".into())),
                ..Default::default()
            },
            refreshed: None,
        }));
    };
    let app = sui_testing::TestApp::from_runtime(crate::build_runtime(shared.clone())?)?;
    let w = app.main_window()?;
    show();
    w.dispatch_event_now(Event::Window(sui::WindowEvent::RedrawRequested))?;
    let snapshot = w.snapshot()?;
    let semantic_text = format!("{:?}", snapshot.accessibility.nodes);
    assert!(!semantic_text.contains("synthetic-display-only"));
    assert!(semantic_text.contains("Private value visible"), "Visible controls: {:?}",snapshot.accessibility.nodes.iter().filter_map(|n|n.name.as_deref()).collect::<Vec<_>>());
    w.dispatch_event_now(Event::Window(sui::WindowEvent::Focused(false)))?;
    w.run_until_idle()?;
    assert!(shared.settings().credentials.revealed.is_none());
    w.dispatch_event_now(Event::Window(sui::WindowEvent::Focused(true)))?;
    w.run_until_idle()?;
    show();
    w.dispatch_event_now(Event::Window(sui::WindowEvent::RedrawRequested))?;
    w.run_until_idle()?;
    w.advance_time(31.0)?;
    w.run_until_idle()?;
    assert!(shared.settings().credentials.revealed.is_none());
    shared.settings_mut().credentials.pending = Some(Action::Reveal);
    w.dispatch_event_now(Event::Window(sui::WindowEvent::Occluded(true)))?;
    w.run_until_idle()?;
    assert!(shared.settings().credentials.pending.is_none());
    Ok(())
}

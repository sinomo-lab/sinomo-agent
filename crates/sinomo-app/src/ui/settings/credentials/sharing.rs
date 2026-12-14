use super::*;
use sinomo_runtime::api::vault::{self, GrantSource};

pub(in crate::ui::settings) fn open_provider_sharing(shared: &Shared) {
    let load = {
        let mut state = shared.settings_mut();
        state.open(SettingsSection::Credentials);
        let form = &mut state.credentials;
        form.close();
        form.page = Page::ProviderSharing;
        !form.requires_passphrase
    };
    if load {
        submit(shared, Action::OpenSharing);
    }
}

pub(super) struct AccountSharing {
    pub reference: ItemRef,
    pub revision: u64,
    pub title: String,
    pub scopes: BTreeSet<(String, String)>,
    pub shared: bool,
    pub complete: bool,
    pub eligible: bool,
}

pub(super) fn accounts(lib: &Library) -> Vec<AccountSharing> {
    let mut rows = Vec::new();
    for item in lib.items.iter().filter(|item| item.owned_here) {
        let grants: BTreeSet<_> = item
            .grants
            .iter()
            .filter(|g| matches!(g.source, GrantSource::Cluster { .. }))
            .cloned()
            .collect();
        let linked = lib.accounts.get(&item.reference.encode());
        let scopes: BTreeSet<_> = linked
            .into_iter()
            .flat_map(|a| &a.scopes)
            .filter(|s| vault::provider::sharing_provider(&s.op).is_some())
            .map(|s| (s.op.clone(), s.dest.clone()))
            .collect();
        if scopes.is_empty() && grants.is_empty() {
            continue;
        }
        let eligible = !scopes.is_empty()
            && scopes
                .iter()
                .all(|(op, dest)| vault::provider::destination_approved(&item.grants, op, dest));
        let complete = grants.first().is_some_and(|g| {
            grants == vault::provider_grants_for_source(g.source.clone(), scopes.iter().cloned())
        });
        rows.push(AccountSharing {
            reference: item.reference.clone(),
            revision: item.revision,
            title: linked.map_or_else(|| item.label.clone(), |a| a.title.clone()),
            scopes,
            shared: !grants.is_empty(),
            complete,
            eligible,
        });
    }
    rows.sort_by(|a, b| a.title.cmp(&b.title));
    rows
}

pub(super) fn changes(form: &CredentialForm) -> Result<Vec<(String, OperatorCommand)>, String> {
    let lib = form.library.as_ref().ok_or("Reload provider sharing.")?;
    let mut changes = Vec::new();
    for row in accounts(lib) {
        let Some(&enabled) = form.sharing_selection.get(&row.reference.encode()) else {
            continue;
        };
        if (enabled && row.complete) || (!enabled && !row.shared) {
            continue;
        }
        if enabled && !row.eligible {
            return Err("Review the account destinations in Providers.".into());
        }
        changes.push((
            row.title,
            OperatorCommand::Edit {
                reference: row.reference,
                change: ItemEdit::SetProviderSharing {
                    revision: row.revision,
                    scopes: if enabled { row.scopes } else { BTreeSet::new() },
                },
            },
        ));
    }
    if changes.is_empty() {
        return Err("No sharing changes to save.".into());
    }
    Ok(changes)
}

pub(super) fn save(
    data: &SinomoDataDir,
    pass: SecretValue,
    changes: Vec<(String, OperatorCommand)>,
) -> Output {
    let mut messages = Vec::new();
    for (title, cmd) in changes {
        let auth = SecretValue::new(pass.expose_secret().to_owned());
        match sinomo_client::vault::manage(data, auth, cmd) {
            Ok(_) => messages.push(format!("{title} — saved")),
            Err(e) => messages.push(format!("{title} — {e}")),
        }
    }
    let library = Library::load(data, pass);
    if let Err(e) = &library {
        messages.push(format!("Refresh failed. {e}"));
    }
    Output::Sharing {
        library,
        feedback: messages.join("\n"),
    }
}

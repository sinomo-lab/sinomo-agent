use super::super::sharing::accounts;
use super::*;

pub(super) fn panel(s: &Shared, r: &ThemeReader, form: &CredentialForm) -> impl Widget + use<> {
    let mut body = column().gap(12.0)
        .with_child(heading(s, "Provider sharing"))
        .with_child(muted_label(s, "Selected accounts allow chat and model discovery on every current and future cluster member. Credentials stay on their approved holders."));
    let Some(lib) = &form.library else {
        return section_panel(
            r,
            body.with_child(pass(s, r)).with_child(action(
                s,
                r,
                "Load provider accounts",
                Action::OpenSharing,
            )),
        );
    };
    let rows = accounts(lib);
    if rows.is_empty() {
        body = body.with_child(primary_label(
            s,
            "No provider accounts available to share on this device.",
        ));
    }
    if lib.provider_warning {
        body = body.with_child(primary_label(
            s,
            "Provider configuration is unavailable. Reload to review current destinations.",
        ));
    }
    let keys: Vec<_> = rows
        .iter()
        .filter(|row| !row.complete && row.eligible)
        .map(|row| row.reference.encode())
        .collect();
    body = body.with_child(pass(s, r));
    if !keys.is_empty() {
        body = body.with_child(btn(s, r, "Share all with cluster", move |s| {
            {
                let mut state = s.settings_mut();
                state.credentials.sharing_selection =
                    keys.iter().cloned().map(|key| (key, true)).collect();
            }
            submit(s, Action::SaveSharing);
        }));
    }
    if !form.sharing_selection.is_empty() {
        body = body.with_child(action(s, r, "Save selection", Action::SaveSharing));
    }
    for row in rows {
        let key = row.reference.encode();
        let selected = form
            .sharing_selection
            .get(&key)
            .copied()
            .unwrap_or(row.shared);
        let state = s.clone();
        let field = key.clone();
        let already_shared = row.shared;
        let already_complete = row.complete;
        let checkbox = Checkbox::new(row.title)
            .checked(selected)
            .enabled(row.eligible || row.shared)
            .theme_when(clone_reader(r))
            .on_change(move |on| {
                let mut settings = state.settings_mut();
                let form = &mut settings.credentials;
                if (on && already_complete) || (!on && !already_shared) {
                    form.sharing_selection.remove(&field);
                } else {
                    form.sharing_selection.insert(field.clone(), on);
                }
                form.feedback.clear();
                form.touch();
            });
        body = body.with_child(checkbox);
        if !row.eligible {
            body = body.with_child(muted_label(
                s,
                "Review the account destinations in Providers before enabling sharing.",
            ));
        } else if row.shared && !row.complete {
            body = body.with_child(muted_label(
                s,
                "Some previously shared permissions differ from the current account settings.",
            ));
        }
        let entries = row
            .scopes
            .into_iter()
            .map(|(op, endpoint)| {
                widgets::Boxed::new(muted_label(
                    s,
                    format!("{} · {endpoint}", operation_name(&op)),
                ))
            })
            .collect();
        body = body.with_child(details(
            s,
            r,
            &format!("provider-sharing-{key}"),
            "exact destinations",
            entries,
        ));
    }
    for item in lib
        .items
        .iter()
        .filter(|i| !i.owned_here && !i.provider_accounts.is_empty())
    {
        body = body.with_child(muted_label(
            s,
            format!(
                "{} · manage sharing on the credential owner",
                item.provider_accounts.join(", ")
            ),
        ));
    }
    section_panel(
        r,
        body.with_child(bar(vec![
            action(s, r, "Reload", Action::OpenSharing),
            btn(s, r, "Back to Providers", |s| {
                s.settings_mut().open(SettingsSection::Providers)
            }),
        ])),
    )
}

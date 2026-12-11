use super::*;

pub(super) fn cleanup(s: &Shared, f: &CredentialForm) -> FieldGroup {
    let mut body = column();
    if f.rekey_pending {
        body = body.with_child(primary_label(s, "Access removed · re-encryption pending"));
    }
    for row in &f.cleanup {
        let device = f
            .library
            .as_ref()
            .map(|l| l.node_name(&row.removal.node))
            .unwrap_or_else(|| row.removal.node.to_string());
        body = body.with_child(primary_label(
            s,
            format!(
                "{device} · through revision {} · {}",
                row.removal.through,
                if row.confirmed {
                    "Cleanup confirmed"
                } else {
                    "Cleanup pending"
                }
            ),
        ));
    }
    if !f.cleanup.is_empty() {
        if let Some(account) = f
            .selected
            .as_ref()
            .and_then(|r| f.library.as_ref()?.accounts.get(&r.encode()))
        {
            body = body.with_child(primary_label(
                s,
                format!("Affected provider accounts · {}", account.title),
            ));
        }
        body=body.with_child(muted_label(s,"If the device was lost, rotate the upstream credential and revoke any active provider sessions."));
    }
    body
}
pub(super) fn directory(s: &Shared, r: &ThemeReader, f: &CredentialForm) -> FieldGroup {
    let refs = f
        .directories
        .iter()
        .map(|d| d.reference.clone())
        .collect::<Vec<_>>();
    let mut body = column()
        .gap(12.)
        .max_width(680.)
        .with_child(heading(s, "Withdrawal directory"))
        .with_child(muted_label(
            s,
            "This device can withdraw the listed permissions without receiving the credential.",
        ))
        .with_child(picker(
            s,
            r,
            "withdraw-item",
            "Credential",
            f.directories
                .iter()
                .map(|d| display_id(&d.label, &d.reference.item))
                .collect(),
            refs.iter().position(|id| Some(id) == f.selected.as_ref()),
            move |f, i| {
                f.selected = refs.get(i).cloned();
                f.withdraw_permit = None;
                f.cleanup.clear();
                f.rekey_pending = false;
                f.replicas = None;
                f.checked = None;
                f.candidate = None;
            },
        ));
    if let Some(d) = f
        .directories
        .iter()
        .find(|d| Some(&d.reference) == f.selected.as_ref())
    {
        let device = |n: &Id| {
            f.library
                .as_ref()
                .map(|l| l.node_name(n))
                .unwrap_or_else(|| n.to_string())
        };
        if d.undescribed_grants > 0 {
            body = body.with_child(muted_label(
                s,
                format!(
                    "{} newer grants are awaiting private descriptions from the owner.",
                    d.undescribed_grants
                ),
            ));
        }
        let mut choices = Vec::new();
        choices.extend(d.grants.iter().map(|g| {
            (
                g.id.clone(),
                format!(
                    "{} · {} on {} · {} · {}",
                    operation_name(&g.grant.operation),
                    workload_name(&g.grant.workload),
                    g.grant
                        .source
                        .member()
                        .map_or_else(|| "Whole cluster".into(), |(node, _)| device(node)),
                    g.grant.destination,
                    duration_name(&g.grant.lifetime)
                ),
            )
        }));
        choices.extend(
            d.replicas
                .iter()
                .map(|(n, id)| (id.clone(), format!("Remove replica · {}", device(n)))),
        );
        let ids = choices.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>();
        let selected = ids
            .iter()
            .position(|id| Some(id) == f.withdraw_permit.as_ref());
        body = body
            .with_child(picker(
                s,
                r,
                "withdraw-permit",
                "Permission",
                choices.into_iter().map(|(_, label)| label).collect(),
                selected,
                move |f, i| f.withdraw_permit = ids.get(i).cloned(),
            ))
            .with_child(pass(s, r))
            .with_child(bar(vec![
                action(s, r, "Confirm withdrawal", Action::Withdraw)
                    .enabled(selected.is_some())
                    .tone(SemanticTone::Danger),
                action(s, r, "Check cleanup", Action::Status),
            ]))
            .with_child(cleanup(s, f));
        if let Some(lib) = &f.library
            && lib.item(&d.reference).is_some_and(|i| i.owned_here)
        {
            let nodes = lib
                .nodes
                .iter()
                .filter(|n| n.node != lib.local)
                .collect::<Vec<_>>();
            let ids = nodes.iter().map(|n| n.node.clone()).collect::<Vec<_>>();
            body = body
                .with_child(heading(s, "Withdrawal device"))
                .with_child(muted_label(
                    s,
                    d.manager.as_ref().map_or_else(
                        || "No withdrawal device prepared.".into(),
                        |n| format!("Prepared on {}", device(n)),
                    ),
                ))
                .with_child(picker(
                    s,
                    r,
                    "withdraw-device",
                    "Device",
                    nodes.iter().map(|n| lib.node_name(&n.node)).collect(),
                    ids.iter().position(|id| Some(id) == f.candidate.as_ref()),
                    move |f, i| {
                        f.candidate = ids.get(i).cloned();
                        f.checked = None;
                    },
                ))
                .with_child(bar(vec![
                    action(s, r, "Verify enrollment", Action::CheckEnrollment),
                    action(s, r, "Authorize withdrawal device", Action::PrepareManager)
                        .enabled(f.checked.is_some()),
                    action(s, r, "Disable delegation", Action::DisableManager)
                        .enabled(d.manager.is_some()),
                ]));
        }
    } else {
        body = body.with_child(pass(s, r));
    }
    body.with_child(bar(vec![
        action(s, r, "Refresh withdrawal directory", Action::Withdrawals),
        btn(s, r, "Close directory", |s| {
            change(s, CredentialForm::close)
        }),
    ]))
}

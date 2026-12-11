use super::*;

pub(super) fn review_panel(
    s: &Shared,
    r: &ThemeReader,
    lib: &Library,
    item: &ItemSummary,
    rev: &Review,
) -> impl Widget + use<> {
    let g = &rev.grant;
    let (destination, field_name) = if g.operation == "record.field.submit" {
        sinomo_runtime::api::vault::records::split_field(&g.destination)
            .map_or((g.destination.as_str(), None), |(url, name)| {
                (url, Some(name))
            })
    } else {
        (g.destination.as_str(), None)
    };
    let node = lib.source_name(&g.source);
    let source_id = match &g.source {
        sinomo_runtime::api::vault::GrantSource::Node { source_node, .. } => format!("Node   {source_node}"),
        sinomo_runtime::api::vault::GrantSource::Cluster { source_cluster } => format!("Cluster   {source_cluster}"),
    };
    let operation = operation_name(&g.operation);
    let question = if rev.revoke {
        format!("Withdraw {}’s access to {}?", rev.subject, item.label)
    } else {
        let effect = match g.operation.as_str() {
            "record.invoice.lookup" => "look up an invoice".to_owned(),
            "record.field.submit" => "submit a private field".to_owned(),
            _ => format!("run “{operation}”"),
        };
        format!("Allow {} to {effect} using {}?", rev.subject, item.label)
    };
    let fact = |name: &str, value: &str| field(s, name, primary_label(s, value));
    let mut scope = column()
        .gap(12.0)
        .with_child(
            Grid::new([GridTrack::Fraction(1.0), GridTrack::Fraction(1.0)])
                .column_gap(12.0)
                .with_child(fact("Requesting node", &node))
                .with_child(fact("Duration", duration_name(&g.lifetime))),
        )
        .with_child(Separator::horizontal().theme_when(clone_reader(r)))
        .with_child(fact("Destination", destination));
    if rev.revoke {
        scope = scope.with_child(fact("Action", &operation));
    }
    if let Some(name) = field_name {
        scope = scope.with_child(fact("Field", name));
    }
    let mut body = column()
        .gap(12.0)
        .with_child(Separator::horizontal().theme_when(clone_reader(r)))
        .with_child(
            column()
                .gap(4.0)
                .with_child(heading(
                    s,
                    if rev.revoke {
                        "Review revocation"
                    } else {
                        "Review use grant"
                    },
                ))
                .with_child(primary_label(s, question)),
        )
        .with_child(inset(r, scope));
    if !rev.revoke
        && item.grants.iter().any(|old| {
            old.source == g.source
                && old.workload == g.workload
                && old.operation == g.operation
                && old.destination == g.destination
        })
    {
        body = body.with_child(primary_label(
            s,
            "Approval replaces the existing grant for this scope.",
        ));
    }
    body.with_child(details(
        s,
        r,
        "vault-reviewed-identities",
        "identifiers",
        vec![
            widgets::Boxed::new(primary_label(
                s,
                format!(
                    "Credential   {} · revision {}",
                    item.reference.item, rev.revision
                ),
            )),
            widgets::Boxed::new(primary_label(s, format!("Workload   {}", g.workload))),
            widgets::Boxed::new(primary_label(s, source_id)),
        ],
    ))
    .with_child(pass(s, r))
    .with_child(bar(vec![
        btn(s, r, "Cancel", |s| change(s, |f| f.review = None))
            .appearance(sui::ButtonAppearance::Ghost),
        action(
            s,
            r,
            if rev.revoke {
                "Confirm revocation"
            } else {
                "Approve grant"
            },
            Action::ConfirmGrant,
        )
        .tone(if rev.revoke {
            SemanticTone::Danger
        } else {
            SemanticTone::Accent
        }),
    ]))
}
pub(super) fn grant_panel(
    s: &Shared,
    r: &ThemeReader,
    lib: &Library,
    item: &ItemSummary,
    d: &Draft,
) -> impl Widget + use<> {
    let nodes = lib.nodes.clone();
    let mut body = column()
        .with_child(Separator::horizontal().theme_when(clone_reader(r)))
        .with_child(heading(s, "Grant use"))
        .with_child(picker(
            s,
            r,
            "vault-grant-node",
            "Requesting node",
            nodes.iter().map(|n| display_id(&n.name, &n.node)).collect(),
            nodes.iter().position(|n| Some(&n.node) == d.node.as_ref()),
            move |f, i| {
                if let (Some(d), Some(n)) = (&mut f.draft, nodes.get(i)) {
                    d.node = Some(n.node.clone())
                }
            },
        ));
    body = body.with_child(bar(vec![
        action(
            s,
            r,
            "Choose agent from conversations",
            Action::Conversations,
        )
        .appearance(sui::ButtonAppearance::Outline),
    ]));
    if !d.conversations.is_empty() {
        let ids = d
            .conversations
            .iter()
            .map(|c| c.id.clone())
            .collect::<Vec<_>>();
        let shared = s.clone();
        body = body.with_child(field(
            s,
            "Conversation",
            Select::new("vault-grant-conversation")
                .options(
                    d.conversations
                        .iter()
                        .map(|c| format!("{} · {}", c.title, c.id)),
                )
                .selected(
                    ids.iter()
                        .position(|id| Some(id) == d.conversation.as_ref()),
                )
                .theme_when(clone_reader(r))
                .on_change(move |i, _| {
                    change(&shared, |f| {
                        if let Some(d) = &mut f.draft {
                            d.conversation = ids.get(i).cloned();
                        }
                    });
                    submit(&shared, Action::Participants);
                }),
        ));
    }
    let mut subjects = Subject::services();
    subjects.extend_from_slice(&d.agents);
    body = body.with_child(picker(
        s,
        r,
        "vault-workload",
        "Workload",
        subjects.iter().map(|v| v.label.clone()).collect(),
        subjects.iter().position(|v| Some(v) == d.subject.as_ref()),
        move |f, i| {
            if let Some(d) = &mut f.draft {
                d.subject = subjects.get(i).cloned();
                d.duration = DurationChoice::Once;
            }
        },
    ));
    let scopes = lib.scopes(item);
    body = body.with_child(picker(
        s,
        r,
        "vault-operation",
        "Permitted action",
        scopes
            .iter()
            .map(|a| {
                if matches!(item.kind, LibraryKind::Fields { .. }) {
                    format!("Submit field · {}", a.dest)
                } else {
                    format!("{} · {}", operation_name(&a.op), a.dest)
                }
            })
            .collect(),
        scopes.iter().position(|v| Some(v) == d.scope.as_ref()),
        move |f, i| {
            if let Some(d) = &mut f.draft {
                d.scope = scopes.get(i).cloned()
            }
        },
    ));
    if matches!(item.kind, LibraryKind::Fields { .. }) {
        body = body.with_child(text(
            s,
            r,
            "vault-grant-destination",
            "HTTPS recipient",
            &d.endpoint,
            |f, v| {
                if let Some(d) = &mut f.draft {
                    d.endpoint = v
                }
            },
        ));
    }
    let mut durations = vec![(DurationChoice::Once, "Once")];
    if d.subject.as_ref().is_some_and(|v| v.session.is_some()) {
        durations.push((DurationChoice::Session, "This session"));
    }
    durations.push((DurationChoice::Ongoing, "Ongoing"));
    body.with_child(picker(
        s,
        r,
        "vault-lifetime",
        "Duration",
        durations.iter().map(|p| p.1.into()).collect(),
        durations.iter().position(|p| p.0 == d.duration),
        move |f, i| {
            if let (Some(d), Some(v)) = (&mut f.draft, durations.get(i)) {
                d.duration = v.0
            }
        },
    ))
    .with_child(bar(vec![
        btn(s, r, "Cancel", |s| change(s, |f| f.draft = None)),
        btn(s, r, "Review grant", |s| {
            change(s, |f| {
                let result = f
                    .draft
                    .as_ref()
                    .zip(f.library.as_ref())
                    .zip(f.item())
                    .ok_or_else(|| "Select a credential.".to_owned())
                    .and_then(|((d, l), i)| d.review(l, i));
                match result {
                    Ok(review) => f.review = Some(review),
                    Err(e) => f.feedback = e,
                }
            })
        })
        .appearance(sui::ButtonAppearance::Filled)
        .tone(SemanticTone::Accent),
    ]))
}

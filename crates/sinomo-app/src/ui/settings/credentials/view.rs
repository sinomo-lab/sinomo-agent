//! Item selection owns the detail and review. Secret-bearing widgets exist only on
//! the protected settings surface and are discarded when that surface closes.
use super::*;
mod sharing;
use sui::{Grid, GridCell, GridTrack};
mod grants;
mod withdrawals;
mod chat_request;
mod management;
use grants::{grant_panel, review_panel};
use management::{create, edit_panel, settings};
use library::{display_id, duration_name, operation_name, workload_name, DurationChoice};
use sinomo_runtime::api::vault::{LibraryKind, records::GrantLifetime};

fn column() -> FieldGroup {
    FieldGroup::new().gap(10.0).fill_width(true)
}
fn emphasis(shared: &Shared, text: impl Into<String>, size: TextSize) -> Label {
    let color = shared.clone();
    let style = shared.clone();
    Label::new(text)
        .color_when(move || palette(&color).text)
        .text_style_when(move || {
            let mut text = body_text_style(&style, size);
            text.weight = FontWeight::SEMIBOLD;
            text
        })
}
fn heading(shared: &Shared, title: &str) -> Label {
    emphasis(shared, title, TextSize::Lg)
}
fn identity_row(icon: Surface, text: impl Widget + 'static) -> Grid {
    Grid::new([GridTrack::Fixed(42.0), GridTrack::Fraction(1.0)])
        .column_gap(12.0)
        .with_cell(
            GridCell::new(0, 0).align(Alignment::Start, Alignment::Center),
            icon,
        )
        .with_cell(
            GridCell::new(0, 1).align(Alignment::Stretch, Alignment::Center),
            text,
        )
}
fn kind_icon(lib: &Library, item: &ItemSummary) -> IconGlyph {
    if lib.accounts.contains_key(&item.reference.encode()) {
        return IconGlyph::Link;
    }
    match &item.kind {
        LibraryKind::Protected | LibraryKind::Login { .. } | LibraryKind::Secret => IconGlyph::Lock,
        LibraryKind::Subscription { .. } => IconGlyph::Link,
        LibraryKind::Note => IconGlyph::FileText,
        LibraryKind::Fields { .. } => IconGlyph::Storage,
        LibraryKind::Module => IconGlyph::Blocks,
    }
}
fn badge(r: &ThemeReader, text: &str, tone: SemanticTone) -> StatusBadge {
    StatusBadge::new(text)
        .tone(tone)
        .theme_when(clone_reader(r))
}
fn icon_tile(s: &Shared, r: &ThemeReader, glyph: IconGlyph) -> Surface {
    let color = s.clone();
    Surface::panel(
        sui::Icon::new(glyph)
            .size(22.0)
            .color_when(move || palette(&color).accent_text),
    )
    .appearance(sui::SurfaceAppearance::Soft)
    .tone(SemanticTone::Accent)
    .border(sui::SurfaceBorder::None)
    .corner_radius(10.0)
    .padding(sui::Insets::all(10.0))
    .theme_when(clone_reader(r))
}
fn section_panel(r: &ThemeReader, content: impl Widget + 'static) -> Surface {
    Surface::panel(content)
        .fill_width(true)
        .padding(sui::Insets::all(16.0))
        .corner_radius(10.0)
        .theme_when(clone_reader(r))
}
fn inset(r: &ThemeReader, content: impl Widget + 'static) -> Surface {
    Surface::new(SurfaceRole::Sidebar, content)
        .corner_radius(7.0)
        .padding(sui::Insets::all(12.0))
        .theme_when(clone_reader(r))
}
fn field(s: &Shared, label: &str, control: impl Widget + 'static) -> SemanticRegion {
    SemanticRegion::new(
        label,
        column()
            .gap(5.0)
            .with_child(muted_label_with_token(s, label, TextSize::Sm))
            .with_child(control),
    )
}
fn btn(
    shared: &Shared,
    r: &ThemeReader,
    label: &str,
    run: impl Fn(&Shared) + 'static,
) -> sui::Button {
    let s = shared.clone();
    sui::Button::new(label.to_owned())
        .appearance(sui::ButtonAppearance::Tonal)
        .tone(SemanticTone::Neutral)
        .theme_when(clone_reader(r))
        .on_press(move || run(&s))
}
fn action(s: &Shared, r: &ThemeReader, label: &str, a: Action) -> sui::Button {
    let button = btn(s, r, label, move |s| submit(s, a));
    match a {
        Action::List
        | Action::ConfirmGrant
        | Action::Login
        | Action::Fields
        | Action::Note
        | Action::Create => button
            .appearance(sui::ButtonAppearance::Filled)
            .tone(SemanticTone::Accent),
        Action::Delete | Action::Remove | Action::Restore => button.tone(SemanticTone::Danger),
        _ => button,
    }
}
fn bar(buttons: Vec<sui::Button>) -> Flex {
    buttons
        .into_iter()
        .fold(Flex::horizontal().wrap(FlexWrap::Wrap).gap(7.0), |b, v| {
            b.with_item(v, FlexItem::new().no_shrink())
        })
}
fn change(s: &Shared, edit: impl FnOnce(&mut CredentialForm)) {
    let mut settings = s.settings_mut();
    let f = &mut settings.credentials;
    f.feedback.clear();
    f.revealed = None;
    f.reveal_until = None;
    f.passphrase.clear();
    f.pending = None;
    edit(f);
    f.touch();
}
fn text(
    s: &Shared,
    r: &ThemeReader,
    name: &str,
    label: &str,
    value: &str,
    set: fn(&mut CredentialForm, String),
) -> impl Widget + use<> {
    let state = s.clone();
    field(
        s,
        label,
        TextInput::new(name)
            .value(value.to_owned())
            .theme_when(clone_reader(r))
            .on_change(move |v| set(&mut state.settings_mut().credentials, v)),
    )
}
fn password(
    s: &Shared,
    r: &ThemeReader,
    name: &str,
    label: &str,
    read: fn(&CredentialForm) -> &str,
    set: fn(&mut CredentialForm, String),
) -> impl Widget + use<> {
    let state = s.clone();
    let current = read(&state.settings().credentials).to_owned();
    field(
        s,
        label,
        PasswordInput::new(name)
            .value(current)
            .theme_when(clone_reader(r))
            .on_change(move |v| set(&mut state.settings_mut().credentials, v)),
    )
}
fn pass(s: &Shared, r: &ThemeReader) -> impl Widget + use<> {
    if !s.settings().credentials.requires_passphrase {
        return Flex::vertical();
    }
    Flex::vertical().with_child(password(
        s,
        r,
        "vault-passphrase",
        "Local vault passphrase",
        |f| &f.passphrase,
        |f, v| f.passphrase = Zeroizing::new(v),
    ))
}
fn picker(
    s: &Shared,
    r: &ThemeReader,
    name: &str,
    label: &str,
    options: Vec<String>,
    selected: Option<usize>,
    set: impl Fn(&mut CredentialForm, usize) + 'static,
) -> SemanticRegion {
    let state = s.clone();
    field(
        s,
        label,
        Select::new(name)
            .placeholder(format!("Choose {}", label.to_lowercase()))
            .options(options)
            .selected(selected)
            .theme_when(clone_reader(r))
            .on_change(move |i, _| change(&state, |f| set(f, i))),
    )
}

pub(in crate::ui::settings) fn section(shared: &Shared, r: &ThemeReader) -> impl Widget + use<> {
    let key = settings_projection(shared, "credential page", |k| {
        (
            k.selected == Some(SettingsSection::Credentials),
            k.credential_reset,
        )
    });
    let s = shared.clone();
    let r = r.clone();
    RebuildOnChange::key_from(key, move |(active, _)| {
        if !active {
            return WidgetPod::new(Label::new(""));
        }
        WidgetPod::new(page(&s, &r))
    })
}

fn page(s: &Shared, r: &ThemeReader) -> impl Widget + use<> {
    let state = s.settings();
    let f = &state.credentials;
    let mut body = column();
    if !f.feedback.is_empty() {
        body = body.with_child(primary_label(s, f.feedback.clone()));
    }
    if f.pending.is_some() {
        return body.with_child(btn(s, r, "Close private view", |s| {
            change(s, CredentialForm::close)
        }));
    }
    if f.page == Page::ProviderSharing {
        return body.with_child(sharing::panel(s, r, f));
    }
    if f.page == Page::Withdrawals {
        return body.with_child(withdrawals::directory(s, r, f));
    }
    if f.page == Page::RestoreReview
        && let Some(preview) = &f.restore_preview
    {
        return body.with_child(management::restore_review(
            s,
            r,
            preview,
        ));
    }
    if f.page == Page::Settings {
        return body.with_child(settings(s, r, f));
    }
    let Some(lib) = &f.library else {
        let intro = identity_row(
            icon_tile(s, r, IconGlyph::Lock),
            column()
                .gap(3.0)
                .with_child(heading(s, "Cluster credential vault"))
                .with_child(muted_label(s, "Browse credentials across the cluster.")),
        );
        return body.max_width(640.0).with_child(section_panel(
            r,
            column()
                .gap(16.0)
                .with_child(intro)
                .with_child(pass(s, r))
                .with_child(bar(vec![
                    action(s, r, "Open library", Action::List),
                    action(s, r, "Withdrawal directory", Action::Withdrawals),
                    btn(s, r, "Vault settings", |s| {
                        change(s, |f| f.navigate(Page::Settings, None, Detail::Access))
                    })
                    .appearance(sui::ButtonAppearance::Ghost),
                ])),
        ));
    };
    if let Some(request) = &f.chat_request {
        return body
            .max_width(680.)
            .with_child(section_panel(r, chat_request::panel(s, r, f, lib, request)));
    }
    if f.page == Page::Create {
        return body.with_child(create(s, r, f));
    }
    let wide = column()
        .gap(16.0)
        .with_child(library_toolbar(s, r, lib))
        .with_child(
            Grid::new([GridTrack::Fixed(230.0), GridTrack::Fraction(1.0)])
                .column_gap(14.0)
                .with_cell(
                    GridCell::new(0, 0).align(Alignment::Stretch, Alignment::Start),
                    section_panel(r, catalog(s, r)),
                )
                .with_cell(
                    GridCell::new(0, 1).align(Alignment::Stretch, Alignment::Start),
                    section_panel(r, detail(s, r, f, lib)),
                ),
        );
    let compact = if f.selected.is_some() {
        column()
            .gap(10.0)
            .with_child(
                Flex::horizontal()
                    .wrap(FlexWrap::Wrap)
                    .align_items(Alignment::Center)
                    .with_item(
                        btn(s, r, "Back to credentials", |s| {
                            change(s, |f| f.navigate(Page::Library, None, Detail::Access))
                        })
                        .icon(IconGlyph::ChevronLeft)
                        .appearance(sui::ButtonAppearance::Ghost),
                        FlexItem::new(),
                    )
                    .spacer()
                    .with_child(close_button(s, r)),
            )
            .with_child(execution_status(s, r, lib, true))
            .with_child(section_panel(r, detail(s, r, f, lib)))
    } else {
        column()
            .gap(12.0)
            .with_child(library_toolbar(s, r, lib))
            .with_child(section_panel(r, catalog(s, r)))
    };
    body.with_child(ConstraintView::new(compact).when(ConstraintQuery::new().min_width(680.), wide))
}
fn close_button(s: &Shared, r: &ThemeReader) -> sui::Button {
    btn(s, r, "Close library", |s| change(s, CredentialForm::close))
        .appearance(sui::ButtonAppearance::Ghost)
}
fn execution_status(
    s: &Shared,
    r: &ThemeReader,
    lib: &Library,
    include_node: bool,
) -> impl Widget + use<> {
    let (status, glyph) = if lib.unlocked {
        ("Execution unlocked", IconGlyph::Unlock)
    } else {
        ("Execution locked", IconGlyph::Lock)
    };
    let text = if include_node {
        format!("{} · {status} at last check", lib.node_name(&lib.local))
    } else {
        format!("{status} at last check")
    };
    Flex::horizontal()
        .gap(5.0)
        .align_items(Alignment::Center)
        .with_child(sui::Icon::new(glyph).size(13.0).theme_when(clone_reader(r)))
        .with_child(muted_label_with_token(s, &text, TextSize::Sm))
}
fn library_toolbar(s: &Shared, r: &ThemeReader, lib: &Library) -> impl Widget + use<> {
    let holder = column()
        .gap(3.0)
        .with_child(emphasis(
            s,
            "Cluster vault",
            TextSize::Lg,
        ))
        .with_child(execution_status(s, r, lib, false));
    Flex::horizontal()
        .wrap(FlexWrap::Wrap)
        .gap(12.0)
        .align_items(Alignment::Center)
        .with_item(holder, FlexItem::new().basis(245.0).grow(1.0))
        .with_item(
            bar(vec![
                btn(s, r, "New credential", |s| {
                    change(s, |f| f.navigate(Page::Create, None, Detail::Edit))
                })
                .icon(IconGlyph::Add)
                .appearance(sui::ButtonAppearance::Outline)
                .tone(SemanticTone::Accent),
                btn(s, r, "Vault settings", |s| {
                    change(s, |f| f.navigate(Page::Settings, None, Detail::Access))
                })
                .appearance(sui::ButtonAppearance::Ghost),
                close_button(s, r),
            ]),
            FlexItem::new(),
        )
}

fn catalog(s: &Shared, r: &ThemeReader) -> impl Widget + use<> {
    let query = s.settings().credentials.search.clone();
    let total = s
        .settings()
        .credentials
        .library
        .as_ref()
        .map_or(0, |lib| lib.items.len());
    let editor = s.clone();
    let filter = TextInput::new("vault-search")
        .value(query)
        .placeholder("Search credentials…")
        .theme_when(clone_reader(r))
        .on_change(move |v| {
            let mut state = editor.settings_mut();
            let f = &mut state.credentials;
            f.search = v;
            f.filter_version = f.filter_version.wrapping_add(1);
        });
    let key = settings_projection(s, "credential search", |k| k.credential_filter);
    let s = s.clone();
    let r = r.clone();
    column()
        .gap(12.0)
        .with_child(emphasis(
            &s,
            format!(
                "{total} saved {}",
                if total == 1 {
                    "credential"
                } else {
                    "credentials"
                }
            ),
            TextSize::Base,
        ))
        .with_child(filter)
        .with_child(RebuildOnChange::key_from(key, move |_| {
            let st = s.settings();
            let f = &st.credentials;
            let Some(lib) = &f.library else {
                return WidgetPod::new(primary_label(&s, ""));
            };
            let search = f.search.trim().to_lowercase();
            let matches: Vec<_> = lib
                .items
                .iter()
                .filter(|i| lib.matches(i, &search))
                .collect();
            if matches.is_empty() {
                return WidgetPod::new(primary_label(
                    &s,
                    if lib.items.is_empty() {
                        "No credentials in this cluster."
                    } else {
                        "No matching credentials."
                    },
                ));
            }
            let rows = matches
                .iter()
                .map(|i| {
                    let detail = lib.accounts.get(&i.reference.encode()).map_or_else(
                        || {
                            let names = i.provider_accounts.join(", ");
                            if names.is_empty() || i.label == names {
                                lib.kind(i).to_string()
                            } else {
                                format!("{} · Used by {names}", lib.kind(i))
                            }
                        },
                        |a| format!("{} · Used by {}", lib.kind(i), a.title),
                    );
                    ListItem::new(i.label.clone())
                        .leading_icon(kind_icon(lib, i))
                        .detail(detail.clone())
                        .semantic_name(format!("{} · {detail}", i.label))
                })
                .collect::<Vec<_>>();
            let selected = matches
                .iter()
                .position(|i| Some(&i.reference) == f.selected.as_ref());
            let ids = matches
                .into_iter()
                .map(|i| i.reference.clone())
                .collect::<Vec<_>>();
            let s = s.clone();
            WidgetPod::new(
                ListView::new("Cluster credentials")
                    .items(rows)
                    .scrolls(false)
                    .row_height(56.)
                    .selected(selected)
                    .theme_when(clone_reader(&r))
                    .on_change(move |i, _| {
                        if let Some(id) = ids.get(i) {
                            change(&s, |f| {
                                f.navigate(Page::Library, Some(id.clone()), Detail::Access)
                            });
                        }
                    }),
            )
        }))
}
fn detail(s: &Shared, r: &ThemeReader, f: &CredentialForm, lib: &Library) -> impl Widget + use<> {
    let Some(item) = f.item() else {
        return column().with_child(identity_row(
            icon_tile(s, r, IconGlyph::Lock),
            column()
                .gap(4.0)
                .with_child(heading(s, "Select a credential"))
                .with_child(muted_label(
                    s,
                    "Review access, approved replicas and recent activity.",
                )),
        ));
    };
    let identity = column()
        .gap(2.0)
        .with_child(muted_label_with_token(s, lib.kind(item), TextSize::Sm))
        .with_child(emphasis(s, &item.label, TextSize::Xl));
    let mut body = column().gap(14.0).with_child(identity_row(
        icon_tile(s, r, kind_icon(lib, item)),
        identity,
    ));
    if let Some(account) = lib.accounts.get(&item.reference.encode()) {
        body = body.with_child(muted_label(s, "Used by provider accounts"));
        body = body.with_child(bar(account
            .links
            .iter()
            .map(|(provider, name)| {
                let provider = provider.clone();
                let name = name.clone();
                let label = format!("{} · {name}", provider_display_name(&provider));
                btn(s, r, &label, move |s| {
                    s.settings_mut().open_used_account(&provider, &name)
                })
                .icon(IconGlyph::Link)
            })
            .collect()));
    } else if !item.provider_accounts.is_empty() {
        let names = item.provider_accounts.join(", ");
        if item.label != names {
            body = body.with_child(muted_label(s, format!("Used by {names}")));
        }
    }
    if let Some(owner) = &item.module_workload {
        let module = owner
            .strip_prefix("component/module-vault/")
            .and_then(|v| v.split_once('/'))
            .map_or(owner.as_str(), |(module, _)| module);
        body = body.with_child(primary_label(s, format!("Owned by {module}")));
        for panel in s.borrow().modules.panels.iter().filter(|p| {
            !p.follows_chat
                && p.entry
                    .as_ref()
                    .is_some_and(|e| module_ids_match(module, &e.module_id.to_string()))
        }) {
            let key = panel.key.clone();
            body = body.with_child(bar(vec![btn(
                s,
                r,
                &format!("Open {}", panel.title),
                move |s| {
                    let active = s
                        .borrow()
                        .modules
                        .panels
                        .iter()
                        .find(|p| p.key == key && p.entry.is_some())
                        .map(|p| p.panel);
                    if let Some(id) = active {
                        s.settings_mut().leave_credentials();
                        crate::ui::dock::show_panel(s, crate::ui::dock::DrawerPanel::Module(id));
                    }
                },
            )]));
        }
    }
    if matches!(item.kind, LibraryKind::Protected) {
        return body.with_child(muted_label(
            s,
            format!(
                "Protected details are available on an approved holder. Holders: {}",
                item.holders
                    .iter()
                    .map(|n| lib.node_name(n))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    if let Some(review) = &f.review {
        return body.with_child(review_panel(s, r, lib, item, review));
    }
    if let Some(d) = &f.draft {
        return body.with_child(grant_panel(s, r, lib, item, d));
    }
    let tabs = [
        (Detail::Access, "Access"),
        (Detail::Replicas, "Replicas"),
        (Detail::Activity, "Activity"),
        (Detail::Edit, "Manage"),
    ];
    let shared = s.clone();
    body = body.with_child(
        sui::TabBar::new("Credential detail")
            .tabs(tabs.iter().map(|t| t.1))
            .selected(tabs.iter().position(|t| t.0 == f.detail))
            .theme_when(clone_reader(r))
            .on_change(move |i, _| {
                if let Some((tab, _)) = tabs.get(i) {
                    change(&shared, |f| {
                        f.navigate(Page::Library, f.selected.clone(), *tab)
                    });
                }
            }),
    );
    match f.detail {
        Detail::Access => {
            let scopes = lib.scopes(item);
            let has_actions = !scopes.is_empty();
            let section_title = heading(s, "Who can use it");
            if item.owned_here && has_actions {
                body = body.with_child(
                    Grid::new([GridTrack::Fraction(1.0), GridTrack::Auto])
                        .column_gap(8.0)
                        .with_cell(
                            GridCell::new(0, 0).align(Alignment::Start, Alignment::Center),
                            section_title,
                        )
                        .with_child(
                            btn(s, r, "Grant use", move |s| {
                                change(s, |f| {
                                    f.draft = Some(Draft {
                                        scope: (scopes.len() == 1).then(|| scopes[0].clone()),
                                        node: f.library.as_ref().and_then(|l| {
                                            (l.nodes.len() == 1).then(|| l.nodes[0].node.clone())
                                        }),
                                        ..Default::default()
                                    })
                                })
                            })
                            .appearance(sui::ButtonAppearance::Filled)
                            .tone(SemanticTone::Accent),
                        ),
                );
            } else {
                body = body.with_child(section_title);
            }
            if matches!(item.kind, LibraryKind::Note) {
                return body.with_child(muted_label(s, "Private notes have no agent actions."));
            }
            if matches!(item.kind, LibraryKind::Module) {
                body = body.with_child(muted_label(
                    s,
                    "The owning module manages its actions and permissions.",
                ));
            }
            if item.grants.is_empty() {
                body = body.with_child(muted_label(s, "No use grants."));
            }
            for g in &item.grants {
                let expired = matches!(&g.lifetime,GrantLifetime::Once(id) if item.unavailable_once.contains(id));
                let row = Grid::new([GridTrack::Fraction(1.0), GridTrack::Auto])
                    .column_gap(8.0)
                    .with_cell(
                        GridCell::new(0, 0).align(Alignment::Start, Alignment::Center),
                        emphasis(s, workload_name(&g.workload), TextSize::Base),
                    )
                    .with_child(badge(
                        r,
                        if expired {
                            "Unavailable"
                        } else {
                            duration_name(&g.lifetime)
                        },
                        if expired {
                            SemanticTone::Warning
                        } else {
                            SemanticTone::Neutral
                        },
                    ));
                let mut grant = column()
                    .gap(6.0)
                    .with_child(row)
                    .with_child(primary_label(
                        s,
                        format!(
                            "{} · From {}",
                            operation_name(&g.operation),
                            lib.source_name(&g.source)
                        ),
                    ))
                    .with_child(muted_label_with_token(s, &g.destination, TextSize::Sm));
                if item.owned_here {
                    let review = Review {
                        reference: item.reference.clone(),
                        revision: item.revision,
                        grant: g.clone(),
                        subject: workload_name(&g.workload),
                        actor: None,
                        revoke: true,
                    };
                    grant = grant.with_child(bar(vec![
                        btn(s, r, "Review revocation", move |s| {
                            change(s, |f| f.review = Some(review.clone()))
                        })
                        .appearance(sui::ButtonAppearance::Ghost),
                    ]));
                }
                body = body.with_child(inset(r, grant));
            }
            if !item.owned_here {
                body = body.with_child(primary_label(
                    s,
                    "Open this item on its owner node to change grants.",
                ));
            } else if !has_actions && !matches!(item.kind, LibraryKind::Module) {
                body = body.with_child(primary_label(
                    s,
                    if lib.provider_warning {
                        "Provider bindings unavailable. Refresh the library to try again."
                    } else {
                        "Link a provider account in Providers to choose provider actions."
                    },
                ));
            }
        }
        Detail::Replicas => {
            body = body.with_child(heading(s, "Approved copies"));
            for n in &item.holders {
                let (status, tone) = match f.replicas.as_ref().and_then(|m| m.get(n)) {
                    Some(ReplicaState::Current(_)) => ("Current", SemanticTone::Success),
                    Some(ReplicaState::Pending) => ("Pending sync", SemanticTone::Info),
                    Some(ReplicaState::Locked) => ("Locked", SemanticTone::Warning),
                    Some(ReplicaState::Unavailable) => ("Unavailable", SemanticTone::Warning),
                    None => ("Status not checked", SemanticTone::Neutral),
                };
                let node = Grid::new([
                    GridTrack::Fixed(18.0),
                    GridTrack::Fraction(1.0),
                    GridTrack::Auto,
                ])
                .gap(8.0)
                .with_cell(
                    GridCell::new(0, 0).align(Alignment::Start, Alignment::Center),
                    sui::Icon::new(IconGlyph::Monitor)
                        .size(16.0)
                        .theme_when(clone_reader(r)),
                )
                .with_cell(
                    GridCell::new(0, 1).align(Alignment::Start, Alignment::Center),
                    emphasis(s, lib.node_name(n), TextSize::Base),
                )
                .with_child(badge(r, status, tone));
                let mut holder = column().with_child(node);
                if item.owned_here
                    && n != &lib.local
                    && !matches!(
                        item.kind,
                        LibraryKind::Module | LibraryKind::Subscription { .. }
                    )
                {
                    let allow = !item.reveal_nodes.contains(n);
                    let target = n.clone();
                    let label = if allow {
                        "Allow reveal"
                    } else {
                        "Revoke reveal"
                    };
                    holder = holder.with_child(btn(
                        s,
                        r,
                        &format!("{label} on {}", lib.node_name(n)),
                        move |s| {
                            change(s, |f| f.reveal_target = Some((target.clone(), allow)));
                        },
                    ));
                }
                body = body.with_child(inset(r, holder));
            }
            if let Some((target, allow)) = &f.reveal_target {
                let note = if *allow {
                    "Allow the local operator to reveal this item after reauthentication"
                } else {
                    "Withdraw human reveal for this item"
                };
                body = body
                    .with_child(primary_label(
                        s,
                        format!("{note} on {} ({target}).", lib.node_name(target)),
                    ))
                    .with_child(action(
                        s,
                        r,
                        if *allow {
                            "Confirm allow reveal"
                        } else {
                            "Confirm revoke reveal"
                        },
                        Action::SetReveal,
                    ));
            }
            body = body.with_child(pass(s, r)).with_child(action(
                s,
                r,
                "Check replica status",
                Action::Status,
            ));
            body = body.with_child(withdrawals::cleanup(s, f));
            if item.owned_here {
                let others = item
                    .holders
                    .iter()
                    .filter(|n| *n != &lib.local)
                    .cloned()
                    .collect::<Vec<_>>();
                if !others.is_empty() {
                    let chosen = others.iter().position(|n| n.as_str() == f.recipient);
                    body = body
                        .with_child(picker(
                            s,
                            r,
                            "vault-remove-node",
                            "Replica",
                            others.iter().map(|n| lib.node_name(n)).collect(),
                            chosen,
                            move |f, i| {
                                if let Some(n) = others.get(i) {
                                    f.recipient = n.to_string()
                                }
                            },
                        ))
                        .with_child(
                            action(s, r, "Remove selected replica", Action::Remove)
                                .enabled(chosen.is_some()),
                        );
                }
                let choices = lib
                    .nodes
                    .iter()
                    .filter(|n| n.node != lib.local)
                    .collect::<Vec<_>>();
                if !choices.is_empty() {
                    let candidate_ids = choices.iter().map(|n| n.node.clone()).collect::<Vec<_>>();
                    body = body
                        .with_child(picker(
                            s,
                            r,
                            "vault-candidate",
                            "Candidate node",
                            choices
                                .iter()
                                .map(|n| display_id(&n.name, &n.node))
                                .collect(),
                            candidate_ids
                                .iter()
                                .position(|n| Some(n) == f.candidate.as_ref()),
                            move |f, i| {
                                f.candidate = candidate_ids.get(i).cloned();
                                f.checked = None;
                                f.recipient.clear();
                            },
                        ))
                        .with_child(
                            action(s, r, "Check enrollment", Action::CheckEnrollment)
                                .enabled(f.candidate.is_some()),
                        );
                }
                if let Some((target, key)) = &f.checked {
                    body = body
                        .with_child(primary_label(
                            s,
                            format!(
                                "Verified enrollment on {}\nRecipient key   {}",
                                lib.node_name(target),
                                key.wrapping_key
                            ),
                        ))
                        .with_child(action(s, r, "Approve replica", Action::Approve).enabled(!item.holders.contains(target)))
                        .with_child(muted_label(s,"A withdrawal device receives private permission descriptions and can remove access to this item."))
                        .with_child(action(s,r,"Authorize withdrawal device",Action::PrepareManager));
                } else {
                    body = body
                        .with_child(text(
                            s,
                            r,
                            "vault-recipient",
                            "Or use signed enrollment details",
                            &f.recipient,
                            |f, v| f.recipient = v,
                        ))
                        .with_child(action(s, r, "Approve signed recipient", Action::Approve));
                }
            }
        }
        Detail::Activity => {
            body = body.with_child(heading(s, "Recent activity"));
            if let Some((events, missing)) = &f.activity {
                if events.is_empty() {
                    body = body.with_child(primary_label(s, "No receipts returned."));
                }
                for e in events {
                    let when = time::OffsetDateTime::from_unix_timestamp(e.time)
                        .ok()
                        .and_then(|t| {
                            t.format(&time::format_description::well_known::Rfc3339)
                                .ok()
                        })
                        .unwrap_or_else(|| e.time.to_string());
                    let outcome = match e.outcome.as_str() {
                        "unknown" => "Outcome unknown",
                        "not_applied" => "Not applied",
                        other => other,
                    };
                    let tone = match e.outcome.as_str() {
                        "completed" => SemanticTone::Success,
                        "failed" | "denied" | "unknown" => SemanticTone::Warning,
                        _ => SemanticTone::Neutral,
                    };
                    let row = Grid::new([GridTrack::Fraction(1.0), GridTrack::Auto])
                        .gap(8.0)
                        .with_cell(
                            GridCell::new(0, 0).align(Alignment::Start, Alignment::Center),
                            emphasis(s, operation_name(&e.operation), TextSize::Base),
                        )
                        .with_child(badge(r, outcome, tone));
                    let mut detail = column()
                        .gap(5.0)
                        .with_child(row)
                        .with_child(primary_label(
                            s,
                            format!(
                                "{} · From {} · Executed on {}",
                                workload_name(&e.workload),
                                lib.node_name(&e.origin),
                                lib.node_name(&e.executor)
                            ),
                        ))
                        .with_child(muted_label_with_token(s, &when, TextSize::Sm));
                    if e.recipient_receipt {
                        detail = detail
                            .with_child(primary_label(s, format!("Receipt {}", e.invocation)));
                        if item.owned_here && e.outcome == "unknown" {
                            let id = e.invocation.to_string();
                            detail = detail.with_child(btn(s, r, "Select receipt", move |s| {
                                change(s, |f| f.receipt_id = id.clone())
                            }));
                        }
                    }
                    body = body.with_child(inset(r, detail));
                }
                for node in missing {
                    body = body.with_child(primary_label(
                        s,
                        format!("History unavailable on {}", lib.node_name(node)),
                    ));
                }
            }
            if item.owned_here {
                body = body
                    .with_child(text(
                        s, r, "vault-operation-receipt", "Receipt ID", &f.receipt_id,
                        |form, value| form.receipt_id = value,
                    ))
                    .with_child(muted_label(
                        s, "Check the recorded result or ask the original recipient for status. The check sends only the receipt ID.",
                    ))
                    .with_child(pass(s, r))
                    .with_child(bar(vec![
                        action(s, r, "Check receipt", Action::Reconcile),
                        action(s, r, "Load recent activity", Action::Recent),
                    ]));
            } else {
                body = body.with_child(primary_label(
                    s,
                    "Review private audit history on the item owner.",
                ));
            }
        }
        Detail::Edit => return body.with_child(edit_panel(s, r, f, item)),
    }
    body
}

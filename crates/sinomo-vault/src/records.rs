use crate::{Error, Item, Result, UseGrant};
#[cfg(feature = "service")]
use crate::{ItemRef, Revision, authority, claims, service::VaultService};
use sinomo_api::vault::{
    self,
    records::{GrantLifetime, LoginValue, PrivateFields, RecordKind, RecordOperation},
};
use sinomo_core::Id;
#[cfg(feature = "service")]
use sinomo_api::vault::records::{AgentActions, RecordBinding};
#[cfg(feature = "service")]
use sinomo_core::{kv::KvEntry, service::ClusterAccess};

pub(crate) use sinomo_api::vault::records::approved_endpoint;
pub(crate) fn library_kind(item: &Item) -> Result<vault::LibraryKind> {
    use vault::LibraryKind;
    if item.module_owner.is_some() {
        return Ok(LibraryKind::Module);
    }
    Ok(match &item.record {
        Some(RecordKind::Login { endpoint }) => LibraryKind::Login {
            endpoint: endpoint.clone(),
        },
        Some(RecordKind::Note) => LibraryKind::Note,
        Some(RecordKind::Fields) => LibraryKind::Fields {
            names: serde_json::from_str::<PrivateFields>(item.value.expose_secret())
                .map_err(|_| Error::Invalid)?
                .into_keys()
                .collect(),
        },
        None => item
            .renewal
            .map_or(LibraryKind::Secret, |p| LibraryKind::Subscription {
                provider: p.provider().into(),
            }),
    })
}
pub(crate) fn validate_record(item: &Item) -> Result<()> {
    let Some(kind) = &item.record else {
        return Ok(());
    };
    if item.module_owner.is_some() || item.renewal.is_some() {
        return Err(Error::Invalid);
    }
    match kind {
        RecordKind::Note => (),
        RecordKind::Login { endpoint } => {
            let info: LoginValue =
                serde_json::from_str(item.value.expose_secret()).map_err(|_| Error::Invalid)?;
            if !approved_endpoint(endpoint)
                || info.username.expose_secret().is_empty()
                || info.username.expose_secret().contains(':')
                || info.password.expose_secret().is_empty()
            {
                return Err(Error::Invalid);
            }
        }
        RecordKind::Fields => {
            let info: PrivateFields =
                serde_json::from_str(item.value.expose_secret()).map_err(|_| Error::Invalid)?;
            if info.is_empty()
                || info.len() > 64
                || info.keys().any(|k| !vault::records::valid_field(k))
            {
                return Err(Error::Invalid);
            }
        }
    }
    if item.grants.iter().any(|g| !permits_operation(item, g)) {
        return Err(Error::Denied);
    }
    Ok(())
}
pub(crate) fn permits_operation(item: &Item, grant: &UseGrant) -> bool {
    if matches!(grant.source, vault::GrantSource::Cluster { .. }) {
        return item.module_owner.is_none()
            && item.record.is_none()
            && matches!(grant.lifetime, GrantLifetime::Ongoing)
            && matches!(
                grant.workload.strip_prefix("component/"),
                Some(vault::MODEL_HOST | vault::FOREGROUND_HOST)
            )
            && vault::provider::sharing_provider(&grant.operation).is_some_and(|provider| {
                item.renewal.map_or_else(
                    || vault::ApiKeyProvider::from_id(provider).is_some(),
                    |p| p.provider() == provider,
                )
            })
            && approved_endpoint(&grant.destination);
    }
    if grant.operation == vault::HUMAN_REVEAL {
        return item.module_owner.is_none()
            && item.renewal.is_none()
            && grant.workload == vault::HUMAN_OPERATOR
            && grant.lifetime == GrantLifetime::Ongoing
            && Id::new(&grant.destination).is_ok();
    }
    if matches!(grant.lifetime, GrantLifetime::Session)
        && !grant
            .workload
            .strip_prefix("agent-session/")
            .is_some_and(|id| Id::new(id).is_ok())
    {
        return false;
    }
    match (&item.record, RecordOperation::parse(&grant.operation)) {
        (None, None) => true,
        (Some(RecordKind::Login { endpoint }), Some(RecordOperation::Invoice)) => {
            grant.destination == *endpoint && approved_endpoint(endpoint)
        }
        (Some(RecordKind::Fields), Some(RecordOperation::Submit)) => {
            vault::records::split_field(&grant.destination).is_some_and(|(url, name)| {
                approved_endpoint(url)
                    && serde_json::from_str::<PrivateFields>(item.value.expose_secret())
                        .is_ok_and(|map| map.contains_key(name))
            })
        }
        _ => false,
    }
}
#[cfg(feature = "service")]
pub(crate) fn matches_scope(
    grant: &UseGrant,
    origin: &Id,
    member: &str,
    workload: &str,
    participant: Option<&Id>,
) -> bool {
    grant.source.member() == Some((origin, member))
        && (grant.workload == workload
            || (!matches!(grant.lifetime, GrantLifetime::Session)
                && workload.starts_with("agent-session/")
                && participant.is_some_and(|agent| grant.workload == format!("agent/{agent}"))))
}
#[cfg(feature = "service")]
pub(crate) fn permits_use(
    cluster: &Id,
    item: &Item,
    grant: &UseGrant,
    origin: &Id,
    member_key: &str,
    workload: &str,
    participant: Option<&Id>,
    operation: &str,
    destination: &str,
) -> bool {
    // Both callers have resolved the exact authenticated origin in this cluster.
    let source_matches = match &grant.source {
        vault::GrantSource::Node { .. } => {
            matches_scope(grant, origin, member_key, workload, participant)
        }
        vault::GrantSource::Cluster { source_cluster } => {
            source_cluster == cluster && grant.workload == workload
        }
    };
    source_matches
        && grant.operation == operation
        && grant.destination == destination
        && permits_operation(item, grant)
}

#[cfg(feature = "service")]
impl VaultService {
    pub(crate) async fn record_menu(
        &self,
        cluster: &dyn ClusterAccess,
        actor: AgentActions,
    ) -> Result<Vec<RecordBinding>> {
        let (id, _) = self.local_ids()?;
        let mut menu = Vec::new();
        for (reference, head) in authority::heads(cluster, &id).await? {
            if !head.is_some_and(|r| r.delegated) {
                continue;
            }
            let input = vault::UseRequest {
                reference,
                agent: Some(actor.session.clone()),
                participant: actor.participant.clone(),
                action: vault::VaultAction::DescribeRecord,
            };
            if let Ok(result) = self.use_local(cluster, vault::MODEL_HOST, input).await {
                let entries: Vec<RecordBinding> =
                    serde_json::from_value(result).map_err(|_| Error::Invalid)?;
                menu.extend(entries);
            }
        }
        Ok(menu)
    }
    pub(crate) async fn describe_record(
        &self,
        cluster: &dyn ClusterAccess,
        reference: &ItemRef,
        head: &KvEntry,
        base: &Revision,
        item: &Item,
        origin: &Id,
        key: &str,
        workload: &str,
        participant: Option<&Id>,
    ) -> Result<serde_json::Value> {
        let mut out = Vec::new();
        for g in &item.grants {
            if !matches_scope(g, origin, key, workload, participant) || !permits_operation(item, g)
            {
                continue;
            }
            let Some(operation) = RecordOperation::parse(&g.operation) else {
                continue;
            };
            if let GrantLifetime::Once(id) = &g.lifetime
                && claims::available(cluster, reference, head, base, id)
                    .await
                    .is_err()
            {
                continue;
            }
            out.push(RecordBinding {
                reference: reference.clone(),
                destination: g.destination.clone(),
                operation,
            });
        }
        serde_json::to_value(out).map_err(|_| Error::Invalid)
    }
}

#[cfg(test)]
mod private_summary_tests {
    use super::*;
    #[test]
    fn credential_library_projects_only_field_names_and_the_bound_login_endpoint() {
        let mut item = Item {
            record: Some(RecordKind::Fields),
            module_owner: None,
            renewal: None,
            label: "Billing".into(),
            value: vault::SecretValue::new(
                r#"{"customer":"fixture-only-customer","region":"fixture-only-region"}"#.into(),
            ),
            grants: Default::default(),
        };
        let kind = library_kind(&item).unwrap();
        assert!(matches!(&kind,vault::LibraryKind::Fields{names} if names==&["customer","region"]));
        assert!(
            !serde_json::to_string(&kind)
                .unwrap()
                .contains("fixture-only")
        );
        item.record = Some(RecordKind::Login {
            endpoint: "https://billing.example.test/invoice".into(),
        });
        assert!(
            matches!(library_kind(&item).unwrap(),vault::LibraryKind::Login{endpoint} if endpoint=="https://billing.example.test/invoice")
        );
        item.record = None;
        assert!(matches!(
            library_kind(&item).unwrap(),
            vault::LibraryKind::Secret
        ));
    }
}

pub(crate) fn edit_value(item: &mut Item, change: vault::ItemEdit) -> Result<()> {
    use vault::ItemEdit;
    match change {
        ItemEdit::SetField { name, value }
            if matches!(item.record, Some(vault::records::RecordKind::Fields))
                && vault::records::valid_field(&name) =>
        {
            let mut fields: vault::records::PrivateFields =
                serde_json::from_str(item.value.expose_secret()).map_err(|_| Error::Invalid)?;
            fields.insert(name, value);
            item.value = crate::SecretValue::new(
                serde_json::to_string(&fields).map_err(|_| Error::Invalid)?,
            );
        }
        ItemEdit::ReplaceLogin(value)
            if matches!(item.record, Some(vault::records::RecordKind::Login { .. })) =>
        {
            item.value =
                crate::SecretValue::new(serde_json::to_string(&value).map_err(|_| Error::Invalid)?);
        }
        ItemEdit::Rename(label) => item.label = label,
        ItemEdit::Rotate(value) => item.value = value,
        _ => return Err(Error::Invalid),
    }
    Ok(())
}

pub(crate) fn reveal_value(item: Item, field: Option<&str>) -> Result<vault::SecretValue> {
    if item.module_owner.is_some() || item.renewal.is_some() {
        return Err(Error::Denied);
    }
    match (&item.record, field) {
        (Some(RecordKind::Login { .. }), Some(name)) => {
            let login: LoginValue =
                serde_json::from_str(item.value.expose_secret()).map_err(|_| Error::Invalid)?;
            match name {
                "username" => Ok(login.username),
                "password" => Ok(login.password),
                _ => Err(Error::ChooseField),
            }
        }
        (Some(RecordKind::Fields), Some(name)) => {
            let mut fields: PrivateFields =
                serde_json::from_str(item.value.expose_secret()).map_err(|_| Error::Invalid)?;
            fields.remove(name).ok_or(Error::ChooseField)
        }
        (None | Some(RecordKind::Note), None) => Ok(item.value),
        _ => Err(Error::ChooseField),
    }
}

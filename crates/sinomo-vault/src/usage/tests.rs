use super::*;
use crate::{renewal::tests::Authority, test_nodes::node};
use sinomo_api::vault::{
    OAuthOperation, RenewalProtocol, SecretValue, VaultAction,
    provider::{ChatAccess, ChatScope, ProviderAccountTarget, ProviderCredential},
};
use std::sync::Arc;

mod cluster_sharing;

struct ChatExecutor;

impl vault::CredentialEffects for ChatExecutor {
    fn execute<'a>(
        &'a self,
        identity: &'a vault::EffectIdentity,
        action: &'a VaultAction,
        _: &'a SecretValue,
    ) -> vault::CredentialEffectFuture<'a> {
        Box::pin(async move {
            assert_eq!(action.operation(), "provider.codex.chat");
            Ok(serde_json::json!(identity.workload))
        })
    }

    fn invalidate(&self, _: Option<&vault::ItemRef>, _: Option<u64>) {}
}

#[test]
fn node_grant_keeps_its_original_signed_bytes() {
    let node = Id::generate();
    let original = format!(
        r#"{{"source_node":"{node}","source_member_key":"key","workload":"component/work","operation":"op","destination":"dest"}}"#
    );
    let grant: crate::UseGrant = serde_json::from_str(&original).unwrap();
    assert_eq!(grant.source.member(), Some((&node, "key")));
    assert_eq!(serde_json::to_string(&grant).unwrap(), original);
    let codec = sinomo_core::network::SinomoObjectCodec::default();
    for source in [
        grant.source.clone(),
        vault::GrantSource::Cluster {
            source_cluster: Id::generate(),
        },
    ] {
        let expected = crate::UseGrant {
            source,
            ..grant.clone()
        };
        let wire = codec.encode(&expected).unwrap();
        assert!(codec.decode::<crate::UseGrant>(&wire).unwrap() == expected);
    }
}

#[tokio::test]
async fn agent_chat_honors_the_connected_model_service_grant() {
    let db = Arc::new(Authority::default());
    let cluster = Id::generate();
    let mut holder = node(db.clone(), &cluster);
    holder.service.executor = Arc::new(ChatExecutor);
    let service = &holder.service;
    let endpoint = "https://codex.example.test/responses";
    let models = "https://codex.example.test/models";
    let (reference, _) = service
        .connect_provider(
            db.as_ref(),
            &holder.store,
            &holder.local,
            ProviderAccountTarget::for_config(&Default::default(), "codex", "work"),
            ProviderCredential::New(SecretValue::new("test credential".into())),
            vec![
                ("provider.codex.chat".into(), endpoint.into()),
                ("provider.codex.models".into(), models.into()),
            ],
        )
        .await
        .unwrap();
    let scope = ChatScope {
        reference: reference.clone(),
        operation: "provider.codex.chat".into(),
        destination: endpoint.into(),
    };
    assert_eq!(
        service
            .chat_access(db.as_ref(), scope.clone())
            .await
            .unwrap(),
        ChatAccess::Authorized
    );
    let session = Id::generate();
    let request = |kind, destination: &str| UseRequest {
        reference: reference.clone(),
        agent: Some(session.clone()),
        participant: None,
        action: VaultAction::OAuth {
            provider: RenewalProtocol::Codex,
            kind,
            endpoint: destination.into(),
            input: serde_json::json!({"model": "gpt-6.2-sol"}),
        },
    };
    let chat = || request(OAuthOperation::Chat, endpoint);
    let invoke = |request| service.use_local(db.as_ref(), vault::MODEL_HOST, request);
    assert_eq!(
        invoke(chat()).await.unwrap(),
        format!("agent-session/{session}")
    );
    assert!(matches!(
        invoke(request(OAuthOperation::Chat, models)).await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        invoke(request(OAuthOperation::Models, models)).await,
        Err(Error::Denied)
    ));

    let grant = crate::UseGrant {
        source: sinomo_api::vault::GrantSource::node(
            holder.node.clone(),
            holder.local.member_key.clone(),
        ),
        workload: format!("component/{}", vault::MODEL_HOST),
        operation: scope.operation,
        destination: scope.destination,
        lifetime: Default::default(),
    };
    let session_grant = crate::UseGrant {
        workload: format!("agent-session/{session}"),
        lifetime: vault::records::GrantLifetime::Session,
        ..grant.clone()
    };
    service
        .update(
            db.as_ref(),
            &cluster,
            &holder.node,
            &holder.store,
            &reference,
            None,
            None,
            Some(vault::ItemEdit::Revoke(grant)),
        )
        .await
        .unwrap();
    // The foreground client still has its own Chat grant.
    assert!(matches!(invoke(chat()).await, Err(Error::Denied)));

    service
        .update(
            db.as_ref(),
            &cluster,
            &holder.node,
            &holder.store,
            &reference,
            None,
            Some(session_grant),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        invoke(chat()).await.unwrap(),
        format!("agent-session/{session}")
    );
    let other_session = UseRequest {
        agent: Some(Id::generate()),
        ..chat()
    };
    assert!(matches!(invoke(other_session).await, Err(Error::Denied)));
}

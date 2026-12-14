use super::*;
use sinomo_core::{
    ClusterMemberRecord, ClusterMemberState,
    network::{NetworkError, ObjectRpcResponse, ObjectRpcResult},
    node::cluster_member_key,
};
use sinomo_module::ComponentObjectRpcTransport;
use std::{future::Future, pin::Pin};

// Carry production vault requests between two services in process. Each direction
// has its own fixed caller identity, including the return confirmation hop.
struct Link {
    peer: VaultService,
    source: Id,
    key: String,
}

impl ComponentObjectRpcTransport for Link {
    fn call(
        &self,
        _: &Id,
        _: ObjectRpcCall,
        _: ClusterObjectRpcOptions,
        _: bool,
    ) -> std::result::Result<ObjectRpcResult, NetworkError> {
        unreachable!("the vault uses async calls")
    }
    fn call_async<'a>(
        &'a self,
        target: &'a Id,
        mut call: ObjectRpcCall,
        _: ClusterObjectRpcOptions,
        _: bool,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<ObjectRpcResult, NetworkError>> + Send + 'a>>
    {
        Box::pin(async move {
            let peer = &self.peer;
            assert_eq!(target, &peer.local_ids().unwrap().1);
            let db = peer.cluster.as_deref().unwrap();
            call.request.body = call.body.collect_to_vec(MAX_RESPONSE).await?;
            let req = call.request;
            let route = req.route.as_str();
            let auth = Some((&self.source, self.key.as_str()));
            let response = match route {
                vault::READY => ObjectRpcResponse::encode_body(
                    route,
                    &peer.replica_state(db, &req.decode_body()?, auth).await,
                ),
                vault::FORWARD => ObjectRpcResponse::encode_body(
                    route,
                    &peer
                        .forwarded(db, &self.source, &self.key, req.decode_body()?)
                        .await,
                ),
                vault::CONFIRM => ObjectRpcResponse::encode_body(
                    route,
                    &peer
                        .confirm(req.decode_body()?, &self.source, &self.key)
                        .unwrap(),
                ),
                vault::provider::HOLDER_CHAT_ACCESS => ObjectRpcResponse::encode_body(
                    route,
                    &peer
                        .holder_chat_access(db, &req.decode_body()?, &self.source, &self.key)
                        .await
                        .unwrap(),
                ),
                _ => panic!("unexpected vault route {route}"),
            }?;
            Ok(ObjectRpcResult::value(response))
        })
    }
}

struct Provider;
impl vault::CredentialEffects for Provider {
    fn execute<'a>(
        &'a self,
        _: &'a vault::EffectIdentity,
        action: &'a VaultAction,
        value: &'a SecretValue,
    ) -> vault::CredentialEffectFuture<'a> {
        Box::pin(async move {
            assert_eq!(value.expose_secret(), "fixture credential");
            Ok(action.operation().into())
        })
    }
    fn invalidate(&self, _: Option<&vault::ItemRef>, _: Option<u64>) {}
}

#[tokio::test]
async fn provider_sharing_applies_to_future_members_at_the_holder() {
    let db = Arc::new(Authority::default());
    let cluster = Id::generate();
    let mut owner = node(db.clone(), &cluster);
    owner.service.executor = Arc::new(Provider);
    let chat = "https://provider.test/responses";
    let models = "https://provider.test/models";
    let mut accounts = Vec::new();
    for name in ["work", "personal"] {
        let scopes = vec![
            ("provider.codex.chat".into(), chat.into()),
            ("provider.codex.models".into(), models.into()),
        ];
        let (reference, _) = owner
            .service
            .connect_provider(
                db.as_ref(),
                &owner.store,
                &owner.local,
                ProviderAccountTarget::for_config(&Default::default(), "codex", name),
                ProviderCredential::New(SecretValue::new("fixture credential".into())),
                scopes.clone(),
            )
            .await
            .unwrap();
        let (head, rev) = authority::resolve(db.as_ref(), &cluster, &reference, &owner.node, None)
            .await
            .unwrap();
        owner
            .service
            .update(
                db.as_ref(),
                &cluster,
                &owner.node,
                &owner.store,
                &reference,
                None,
                None,
                Some(vault::ItemEdit::SetProviderSharing {
                    revision: crate::withdrawal::effect_epoch(&head, &rev),
                    scopes: scopes.into_iter().collect(),
                }),
            )
            .await
            .unwrap();
        accounts.push(reference);
    }

    let mut laptop = node(db.clone(), &cluster);
    laptop.service.live.lock().unwrap().store.lock();
    owner.service.transport = Some(Arc::new(Link {
        peer: laptop.service.clone(),
        source: owner.node.clone(),
        key: owner.local.member_key.clone(),
    }));
    laptop.service.transport = Some(Arc::new(Link {
        peer: owner.service.clone(),
        source: laptop.node.clone(),
        key: laptop.local.member_key.clone(),
    }));
    let session = Id::generate();
    let request = |reference: &vault::ItemRef, kind, endpoint: &str, agent| UseRequest {
        reference: reference.clone(),
        agent,
        participant: None,
        action: VaultAction::OAuth {
            provider: RenewalProtocol::Codex,
            kind,
            endpoint: endpoint.into(),
            input: serde_json::json!({}),
        },
    };
    let use_chat = |reference: &vault::ItemRef, url: &str| {
        laptop.service.use_local(
            db.as_ref(),
            vault::MODEL_HOST,
            request(reference, OAuthOperation::Chat, url, Some(session.clone())),
        )
    };
    for reference in &accounts {
        let scope = ChatScope {
            reference: reference.clone(),
            operation: "provider.codex.chat".into(),
            destination: chat.into(),
        };
        assert_eq!(
            laptop
                .service
                .chat_access(db.as_ref(), scope)
                .await
                .unwrap(),
            ChatAccess::Authorized
        );
        assert_eq!(
            use_chat(reference, chat).await.unwrap(),
            "provider.codex.chat"
        );
        assert_eq!(
            laptop
                .service
                .use_local(
                    db.as_ref(),
                    vault::FOREGROUND_HOST,
                    request(reference, OAuthOperation::Models, models, None)
                )
                .await
                .unwrap(),
            "provider.codex.models"
        );
        assert!(matches!(
            use_chat(reference, "https://different.test").await,
            Err(Error::Denied)
        ));
        assert!(matches!(
            laptop
                .service
                .use_local(
                    db.as_ref(),
                    vault::FOREGROUND_HOST,
                    request(reference, OAuthOperation::Usage, models, None)
                )
                .await,
            Err(Error::Denied)
        ));
    }
    let reference = &accounts[0];
    let (head, rev) = authority::resolve(db.as_ref(), &cluster, reference, &owner.node, None)
        .await
        .unwrap();
    assert_eq!(rev.placement.recipients.len(), 1);
    assert!(rev.placement.recipients.contains_key(&owner.node));
    let epoch = crate::withdrawal::effect_epoch(&head, &rev);
    let redirected = vault::ItemEdit::SetProviderSharing {
        revision: epoch,
        scopes: [(
            "provider.codex.chat".into(),
            "https://different.test".into(),
        )]
        .into(),
    };
    assert!(matches!(
        owner
            .service
            .update(
                db.as_ref(),
                &cluster,
                &owner.node,
                &owner.store,
                reference,
                None,
                None,
                Some(redirected)
            )
            .await,
        Err(Error::UnapprovedProviderDestination)
    ));
    let stop = |revision| {
        Some(vault::ItemEdit::SetProviderSharing {
            revision,
            scopes: Default::default(),
        })
    };
    assert!(matches!(
        owner
            .service
            .update(
                db.as_ref(),
                &cluster,
                &owner.node,
                &owner.store,
                reference,
                None,
                None,
                stop(epoch - 1)
            )
            .await,
        Err(Error::ReviewChanged)
    ));
    // Revoking use remains possible without a readable OAuth token slot.
    db.0.lock()
        .unwrap()
        .delete(crate::renewal::slot_key(reference, head.version.0))
        .unwrap();
    owner
        .service
        .update(
            db.as_ref(),
            &cluster,
            &owner.node,
            &owner.store,
            reference,
            None,
            None,
            stop(epoch),
        )
        .await
        .unwrap();
    assert!(matches!(
        use_chat(reference, chat).await,
        Err(Error::Denied)
    ));
    assert_eq!(
        use_chat(&accounts[1], chat).await.unwrap(),
        "provider.codex.chat"
    );

    let key = cluster_member_key(&laptop.node);
    for state in [ClusterMemberState::Pending, ClusterMemberState::Removed] {
        {
            let mut kv = db.0.lock().unwrap();
            let mut member: ClusterMemberRecord = kv.get(&key).unwrap().decode().unwrap();
            member.state = state;
            kv.put_serde(key.clone(), &member, None).unwrap();
        }
        assert!(use_chat(&accounts[1], chat).await.is_err());
    }
}

//! One owned direct exchange. No service, writer, topology read or
//! publication capability can travel with the network wait.
use super::*;

#[derive(Debug, Default)]
pub(crate) enum InlineExchange {
    #[default]
    Ready,
    Waiting(Box<DirectRound>),
    Answered(Box<DirectRound>),
    Consumed,
}

#[derive(Debug)]
pub(crate) struct DirectRound {
    requirement: DfsMetadataCommitRequirement,
    groups: Vec<DfsMetadataJournalBatchDirectGroup>,
    fanout: std::sync::Mutex<DfsMetadataAuthorityFanout>,
    outside: Option<OutsideHolder>,
    replies: BTreeMap<NodeId, DfsMetadataJournalBatchResponse>,
}

#[derive(Debug)]
pub(super) struct OutsideHolder {
    node: NodeId,
    request_id: String,
    generation: u64,
    reply: Option<DfsStageBlobResponse>,
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    // One additional holder is necessary for W=2 when the second copy is
    // outside the write set. Do not park waiting for optional repairs.
    pub(super) fn start_outside_holder(
        &mut self,
        round: &mut crate::service_single_round::DfsHolderRound,
        fanout: &mut DfsMetadataAuthorityFanout,
    ) -> Result<Option<OutsideHolder>, DfsError> {
        let Some(target) = round.outside.first().cloned() else {
            return Ok(None);
        };
        if round.outside.len() != 1 || round.write.holders.len() != round.write.min_commit_replicas
        {
            return Ok(None);
        }
        let Some(message) = self.holder_confirmation_request(round, &target, true)? else {
            return Ok(None);
        };
        let DfsNetworkMessage::StageBlob(stage) = &message.message else {
            unreachable!()
        };
        let holder = OutsideHolder {
            node: target,
            request_id: stage.request_id.clone(),
            generation: stage.receipt_generation,
            reply: None,
        };
        Ok(matches!(
            self.transport
                .send_routed_message_on_metadata_authority_fanout(fanout, message),
            Ok(None)
        )
        .then_some(holder))
    }
}

impl InlineExchange {
    pub(crate) fn waiting(&self) -> bool {
        matches!(self, Self::Waiting(_))
    }

    #[tracing::instrument(
        target = "sinomo.perf",
        level = "trace",
        name = "dfs.write.exchange",
        skip_all,
        fields(stage = "dfs.write.exchange")
    )]
    pub(crate) async fn wait(&mut self, served: &DfsServedRequestScope) {
        let Self::Waiting(mut round) = std::mem::take(self) else {
            unreachable!()
        };
        let fanout = round.fanout.get_mut().unwrap();
        let until = fanout.deadline().into_iter().chain(served.deadline()).min();
        let expiry = async {
            if let Some(deadline) = until {
                tokio::time::sleep_until(deadline.into()).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let cancelled = served.cancellation().cancelled();
        tokio::pin!(expiry, cancelled);
        loop {
            tokio::select! {
                biased;
                _ = &mut cancelled => break,
                _ = &mut expiry => break,
                event = fanout.next_event_async() => {
                    match event {
                        Some(DfsMetadataAuthorityFanoutEvent::Direct {target_node_id, result: Ok(response)}) => {
                            round.replies.insert(target_node_id, response);
                        }
                        Some(DfsMetadataAuthorityFanoutEvent::Routed {target_node_id, result: Ok(mut messages)}) => {
                            let Some(ask) = &mut round.outside else { break };
                            if messages.len() != 1 || target_node_id != ask.node { break; }
                            let message = messages.pop().unwrap();
                            let primary = round.groups.first().and_then(|g| g.command.source_node_id.as_ref());
                            if message.source_node_id != ask.node || Some(&message.target_node_id) != primary {
                                break;
                            }
                            let DfsNetworkMessage::StageBlobResponse(reply) = message.message else { break };
                            ask.reply = Some(reply);
                        }
                        _ => break,
                    }
                }
            }
        }
        *self = Self::Answered(round);
    }

    pub(super) fn capture(
        &mut self,
        requirement: &DfsMetadataCommitRequirement,
        groups: Vec<DfsMetadataJournalBatchDirectGroup>,
        fanout: DfsMetadataAuthorityFanout,
        outside: Option<OutsideHolder>,
    ) {
        *self = Self::Waiting(Box::new(DirectRound {
            requirement: requirement.clone(),
            groups,
            outside,
            fanout: std::sync::Mutex::new(fanout),
            replies: Default::default(),
        }));
    }

    pub(super) fn take_answers(&mut self) -> Option<Box<DirectRound>> {
        if !matches!(self, Self::Answered(_)) {
            return None;
        }
        let Self::Answered(round) = std::mem::replace(self, Self::Consumed) else {
            unreachable!()
        };
        Some(round)
    }
}

impl DirectRound {
    // Apply no partial observations. A changed cut that cannot prove
    // ancestry or any failed call requires fresh probes under admission.
    pub(super) fn validate(
        &self,
        shard: &DfsMetadataShardConfig,
        operation: &DfsMetadataAuthorityOperation,
        requirement: &DfsMetadataCommitRequirement,
        targets: &BTreeSet<NodeId>,
        holders: &crate::service_single_round::DfsHolderRound,
    ) -> Option<&DfsMetadataPrefixProof> {
        if self.requirement != *requirement
            || holders
                .outside
                .iter()
                .ne(self.outside.iter().map(|ask| &ask.node))
            || self.replies.keys().ne(targets.iter())
        {
            return None;
        }
        let prefix = &self
            .groups
            .first()?
            .command
            .authority_probe
            .as_ref()?
            .prepared_prefix;
        for target in targets {
            let group = self
                .groups
                .iter()
                .find(|g| g.target_node_ids.contains(target))?;
            let probe = group.command.authority_probe.as_ref()?;
            let reply = self.replies.get(target)?;
            if probe.expected_shard != *shard
                || probe.operation != *operation
                || &probe.prepared_prefix != prefix
                || probe.holder_statement != holders.asks_statement_of(target)
                || !matches!(
                    metadata_authority_direct_reply(&group.command, reply),
                    MetadataAuthorityDirectReply::Acknowledged
                )
                || reply.holder_content_missing
            {
                return None;
            }
        }
        Some(prefix)
    }

    pub(super) fn confirm_outside<T: DfsMessageTransport>(
        &self,
        service: &mut NetworkedDfsService<T>,
        round: &mut crate::service_single_round::DfsHolderRound,
    ) -> bool {
        let Some(ask) = &self.outside else {
            return true;
        };
        let Some(reply) = &ask.reply else {
            return false;
        };
        if reply.replica_node_id != ask.node
            || reply.intent_id != round.write.intent_id
            || reply.request_id != ask.request_id
            || reply.receipt_generation != ask.generation
            || service
                .ensure_stage_response_matches_pending(reply, &round.write.content_hash)
                .is_err()
            || !matches!(
                service.record_holder_confirmation_answer(reply.clone()),
                Ok(Some(NetworkedDfsServiceEvent::BlobStaged { .. }))
            )
        {
            return false;
        }
        round.confirm_outside(&ask.node);
        true
    }

    pub(super) fn record(
        &self,
        local: &NodeId,
        shard: &DfsMetadataShardId,
        holders: &mut crate::service_single_round::DfsHolderRound,
    ) {
        for (target, reply) in &self.replies {
            holders.member_acknowledged(target, reply.holder_content_missing);
            crate::write_set_member_evidence::record_metadata_member_view(
                local,
                shard,
                target,
                reply.member_view.as_ref(),
            );
        }
    }
}

//! One owned authority exchange. No service, writer, topology read or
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
    direct: BTreeSet<NodeId>,
    routed: BTreeMap<NodeId, DfsMetadataJournalBatchCommand>,
    retry: BTreeSet<NodeId>,
    hedge_at: Instant,
    interval: Duration,
    supporting: BTreeSet<NodeId>,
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
    pub(crate) async fn wait(&mut self, served: Option<&DfsServedRequestScope>) {
        let Self::Waiting(mut round) = std::mem::take(self) else {
            unreachable!()
        };
        let until = round
            .fanout
            .get_mut()
            .unwrap()
            .deadline()
            .into_iter()
            .chain(served.and_then(DfsServedRequestScope::deadline))
            .min();
        let cancelled = async {
            if let Some(served) = served {
                served.cancellation().cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(cancelled);
        // A sleeping caller owns no service or worker thread. Re-enter for
        // a routed send only when a direct peer failed or its hedge is due.
        while !round.complete() && !metadata_authority_deadline_passed(until) {
            let wake = round
                .direct
                .iter()
                .any(|t| !round.routed.contains_key(t))
                .then_some(round.hedge_at)
                .into_iter()
                .chain(until)
                .min();
            if !round.retry.is_empty() || metadata_authority_deadline_passed(wake) {
                break;
            }
            let timer = async {
                if let Some(deadline) = wake {
                    tokio::time::sleep_until(deadline.into()).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let event = tokio::select! {
                biased;
                _ = &mut cancelled => break,
                event = round.fanout.get_mut().unwrap().next_event_async() => event,
                _ = timer => break,
            };
            let Some(event) = event else { break };
            round.observe(event);
        }
        *self = Self::Answered(round);
    }

    pub(super) fn capture(
        &mut self,
        requirement: &DfsMetadataCommitRequirement,
        groups: Vec<DfsMetadataJournalBatchDirectGroup>,
        fanout: DfsMetadataAuthorityFanout,
        outside: Option<OutsideHolder>,
        holders: &crate::service_single_round::DfsHolderRound,
        interval: Duration,
    ) {
        let direct = groups
            .iter()
            .flat_map(|g| g.target_node_ids.iter().cloned())
            .collect::<BTreeSet<_>>();
        let supporting = direct
            .iter()
            .filter(|t| holders.carries_content_to(t))
            .cloned()
            .collect();
        *self = Self::Waiting(Box::new(DirectRound {
            direct,
            supporting,
            interval,
            hedge_at: Instant::now() + interval,
            routed: Default::default(),
            retry: Default::default(),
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
    fn command(&self, target: &NodeId) -> Option<&DfsMetadataJournalBatchCommand> {
        self.groups
            .iter()
            .find(|g| g.target_node_ids.contains(target))
            .map(|g| &g.command)
    }

    fn complete(&self) -> bool {
        self.groups.iter().all(|g| {
            g.target_node_ids
                .iter()
                .all(|t| self.replies.contains_key(t))
        }) && self.outside.as_ref().is_none_or(|ask| ask.reply.is_some())
    }

    fn observe(&mut self, event: DfsMetadataAuthorityFanoutEvent) {
        match event {
            DfsMetadataAuthorityFanoutEvent::Direct {
                target_node_id: peer,
                result,
            } => {
                if !self.direct.remove(&peer) {
                    return;
                }
                let Some(cmd) = self.command(&peer) else {
                    return;
                };
                if let Ok(reply) = result
                    && !matches!(
                        metadata_authority_direct_reply(cmd, &reply),
                        MetadataAuthorityDirectReply::Unconfirmed
                    )
                {
                    self.replies.insert(peer, reply);
                } else if !self.routed.contains_key(&peer) {
                    self.retry.insert(peer);
                }
            }
            DfsMetadataAuthorityFanoutEvent::Routed {
                target_node_id: peer,
                result,
            } => {
                let command = self.routed.remove(&peer);
                let Ok(mut messages) = result else { return };
                // This route has a single direct answer to the exact local
                // sender. Never consume a different peer's message as proof.
                if messages.len() != 1 {
                    return;
                }
                let message = messages.pop().unwrap();
                let primary = self
                    .groups
                    .first()
                    .and_then(|g| g.command.source_node_id.as_ref());
                if message.source_node_id != peer || Some(&message.target_node_id) != primary {
                    return;
                }
                match message.message {
                    DfsNetworkMessage::StageBlobResponse(reply) => {
                        if let Some(ask) = &mut self.outside
                            && peer == ask.node
                        {
                            ask.reply = Some(reply);
                        }
                    }
                    DfsNetworkMessage::MetadataJournalBatchResponse(reply) => {
                        if let Some(cmd) = command
                            && matches!(
                                metadata_authority_direct_reply(&cmd, &reply),
                                MetadataAuthorityDirectReply::Acknowledged
                            )
                        {
                            // Keep the exact command that produced this
                            // reply for independent validation at publication.
                            self.direct.remove(&peer);
                            self.routed.insert(peer.clone(), cmd);
                            self.replies.insert(peer, reply);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// Never use the current sequence alone. The caller also checks this
    /// prefix against the certified journal before consuming any answers.
    pub(super) fn scope(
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
            || self
                .groups
                .iter()
                .map(|g| g.target_node_ids.len())
                .sum::<usize>()
                != targets.len()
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
            let probe = self.command(target)?.authority_probe.as_ref()?;
            if probe.expected_shard != *shard
                || probe.operation != *operation
                || &probe.prepared_prefix != prefix
                || probe.holder_statement != holders.asks_statement_of(target)
                || self.supporting.contains(target) != holders.carries_content_to(target)
            {
                return None;
            }
        }
        Some(prefix)
    }

    pub(super) fn acknowledged(&self, targets: &BTreeSet<NodeId>) -> bool {
        self.replies.keys().eq(targets.iter())
            && self.replies.iter().all(|(target, reply)| {
                self.routed
                    .get(target)
                    .filter(|c| c.request_id == reply.request_id)
                    .or_else(|| self.command(target))
                    .is_some_and(|command| {
                        matches!(
                            metadata_authority_direct_reply(command, reply),
                            MetadataAuthorityDirectReply::Acknowledged
                        )
                    })
            })
    }

    /// Run sends only under the service's normal routing checks. A slow
    /// direct call stays in flight. A failed call gets the entire command,
    /// and a still-silent call gets only a prefix confirmation.
    pub(super) fn continue_calls<T: DfsMessageTransport>(
        &mut self,
        service: &mut NetworkedDfsService<T>,
    ) -> bool {
        let mut peers = std::mem::take(&mut self.retry);
        if Instant::now() >= self.hedge_at {
            peers.extend(self.direct.iter().cloned());
            self.interval = metadata_authority_next_resend_interval(self.interval);
            self.hedge_at = Instant::now() + self.interval;
        }
        for peer in peers {
            if self.routed.contains_key(&peer) || self.replies.contains_key(&peer) {
                continue;
            }
            let Some(original) = self.command(&peer) else {
                continue;
            };
            let mut command = if self.direct.contains(&peer) {
                metadata_authority_hedge_command(original)
            } else {
                original.clone()
            };
            command.request_id = service.next_request_id();
            command
                .authority_probe
                .as_mut()
                .expect("authority probe")
                .probe_id = sinomo_core::Id::generate().to_string();
            let message = service.next_dfs_routed_message(
                &peer,
                DfsNetworkMessage::MetadataJournalBatch(command.clone()),
            );
            if matches!(
                service
                    .transport
                    .send_routed_message_on_metadata_authority_fanout(
                        self.fanout.get_mut().unwrap(),
                        message
                    ),
                Ok(None)
            ) {
                self.routed.insert(peer, command);
            }
        }
        !self.complete() && self.fanout.get_mut().unwrap().in_flight() > 0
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

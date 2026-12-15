//! One owned authority exchange. No service, writer, topology read or
//! publication capability can travel with the network wait.
use super::*;

pub(super) mod limits;

#[derive(Debug, Default)]
pub(crate) struct InlineExchange {
    pub(crate) configuration:
        Option<tokio::sync::watch::Receiver<std::sync::Arc<crate::DfsConfigurationSnapshot>>>,
    pub(super) phase: Phase,
    // Only for deciding whether ordinary replication made progress.
    // The original prepare still needs fresh, operation-bound answers.
    pub(super) catch_up: BTreeMap<NodeId, u64>,
}

#[derive(Debug, Default)]
pub(super) enum Phase {
    #[default]
    Ready,
    Publishing {
        _lane: std::sync::Arc<crate::DfsMetadataPublishScheduler>,
        next: tokio::sync::watch::Receiver<()>,
        deadline: Option<Instant>,
    },
    Capacity(limits::CapacityWait),
    Granted(limits::Reservation),
    Waiting(Box<DirectRound>),
    Answered(Box<DirectRound>),
}

#[derive(Debug)]
pub(crate) struct DirectRound {
    requirement: DfsMetadataCommitRequirement,
    groups: Vec<DfsMetadataJournalBatchDirectGroup>,
    fanout: std::sync::Mutex<DfsMetadataAuthorityFanout>,
    outside: BTreeMap<NodeId, OutsideHolder>,
    // A scheduling hint only. Re-entry uses the current local copy and
    // validates every answer again before the normal W calculation.
    missing: BTreeSet<NodeId>,
    needed: usize,
    write: crate::single_round::DfsPreparedWriteHolders,
    replies: BTreeMap<NodeId, DfsMetadataJournalBatchResponse>,
    direct: BTreeSet<NodeId>,
    routed: BTreeMap<NodeId, DfsMetadataJournalBatchCommand>,
    // A routed confirmation spends no upload. If it finds a stalled
    // direct call, the same peer can take the full preparation once.
    routed_bodies: BTreeSet<NodeId>,
    last_upload: BTreeMap<NodeId, u64>,
    hedge: BTreeMap<NodeId, Option<u64>>,
    retry: BTreeSet<NodeId>,
    hedge_at: Option<Instant>,
    interval: Duration,
    supporting: BTreeSet<NodeId>,
    _reservation: Option<limits::Reservation>,
}

#[derive(Debug)]
pub(super) struct OutsideHolder {
    request_id: String,
    generation: u64,
    reply: Option<DfsStageBlobResponse>,
}

impl OutsideHolder {
    /// A fanout abandoned at W will never drive a late stage callback.
    /// Retire only its correlation, without confirming the missing copy.
    fn retire<T: DfsMessageTransport>(
        &self,
        service: &mut NetworkedDfsService<T>,
        intent: &str,
        peer: &NodeId,
    ) {
        if let Some(pending) = service.writes.pending_writes.get_mut(intent)
            && pending.stage_inflight_request_ids.get(peer) == Some(&self.request_id)
        {
            pending.stage_inflight_request_ids.remove(peer);
        }
    }
}

impl<T: DfsMessageTransport> NetworkedDfsService<T> {
    /// All outside transfers run on this operation's own fanout. An
    /// unreachable holder cannot contribute a receipt and need not stop
    /// another holder from satisfying W.
    pub(super) fn capture_outside_holders(
        &mut self,
        round: &mut crate::service_single_round::DfsHolderRound,
        fanout: &mut DfsMetadataAuthorityFanout,
    ) -> Result<BTreeMap<NodeId, OutsideHolder>, DfsError> {
        let mut asks = BTreeMap::new();
        for target in round.outside.clone() {
            let with_bytes = round.carry_content || self.holder_round_content(round).is_some();
            let Some(message) = self.holder_confirmation_request(round, &target, with_bytes)?
            else {
                continue;
            };
            let DfsNetworkMessage::StageBlob(stage) = &message.message else {
                unreachable!()
            };
            let holder = OutsideHolder {
                request_id: stage.request_id.clone(),
                generation: stage.receipt_generation,
                reply: None,
            };
            if matches!(
                self.transport
                    .send_routed_message_on_metadata_authority_fanout(fanout, message),
                Ok(None)
            ) {
                asks.insert(target, holder);
            } else {
                holder.retire(self, &round.write.intent_id, &target);
            }
        }
        Ok(asks)
    }
}

impl InlineExchange {
    pub(crate) fn waiting(&self) -> bool {
        matches!(
            self.phase,
            Phase::Waiting(_) | Phase::Capacity(_) | Phase::Publishing { .. }
        )
    }

    /// Foreground work reaches here after the host returns the worker,
    /// service, checkout and admission. Recovery waits on its own release.
    pub(crate) async fn wait(&mut self, served: Option<&DfsServedRequestScope>) {
        if let Phase::Waiting(round) = &mut self.phase
            && !served.is_some_and(|caller| caller.cancellation().is_cancelled())
        {
            // Peer tasks inherit the server context. Keep both timers
            // independent of the lifetimes of those tasks.
            // Start the hedge clock at dispatch without extending the caller.
            let _dispatch = tracing::trace_span!(target: "sinomo.perf", "dfs.write.dispatch", stage = "dfs.write.dispatch");
            round
                .hedge_at
                .get_or_insert_with(|| Instant::now() + round.interval);
            round.fanout.get_mut().unwrap().dispatch_captured();
        }
        self.wait_for_replies(served).await;
    }

    #[tracing::instrument(
        target = "sinomo.perf",
        level = "trace",
        name = "dfs.write.exchange",
        skip_all,
        fields(stage = match self.phase {
            Phase::Capacity(_) => "dfs.write.peer_capacity",
            Phase::Publishing {..} => "dfs.write.catch_up",
            _ => "dfs.write.exchange",
        })
    )]
    async fn wait_for_replies(&mut self, served: Option<&DfsServedRequestScope>) {
        let mut round = match std::mem::take(&mut self.phase) {
            Phase::Capacity(wait) => {
                if let Some(lease) = wait.wait().await {
                    self.phase = Phase::Granted(lease);
                }
                return;
            }
            Phase::Publishing {
                _lane,
                mut next,
                deadline,
            } => {
                // The served future owns the original caller deadline.
                // Maintenance may also have its own operation deadline.
                match deadline {
                    Some(end) => {
                        let _ = tokio::time::timeout_at(end.into(), next.changed()).await;
                    }
                    None => {
                        let _ = next.changed().await;
                    }
                }
                return;
            }
            Phase::Waiting(round) => round,
            _ => unreachable!(),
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
                .any(|t| !round.routed.contains_key(t) && !round.routed_bodies.contains(t))
                .then_some(round.hedge_at)
                .flatten()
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
            let change = async {
                match self.configuration.as_mut() {
                    Some(rx) => rx
                        .changed()
                        .await
                        .ok()
                        .map(|()| std::sync::Arc::clone(&rx.borrow_and_update())),
                    None => std::future::pending().await,
                }
            };
            let event = tokio::select! {
                biased;
                _ = &mut cancelled => break,
                current = change => {
                    if current.is_some_and(|snapshot| round.authority_changed(&snapshot)) {
                        break;
                    }
                    if self.configuration.as_ref().is_some_and(|c| c.has_changed().is_err()) {
                        self.configuration = None;
                    }
                    continue;
                }
                event = round.fanout.get_mut().unwrap().next_event_async() => event,
                _ = timer => break,
            };
            let Some(event) = event else { break };
            round.observe(event);
        }
        self.phase = Phase::Answered(round);
    }

    pub(super) fn capture(
        &mut self,
        requirement: &DfsMetadataCommitRequirement,
        groups: Vec<DfsMetadataJournalBatchDirectGroup>,
        fanout: DfsMetadataAuthorityFanout,
        outside: BTreeMap<NodeId, OutsideHolder>,
        holders: &crate::service_single_round::DfsHolderRound,
        interval: Duration,
        reservation: Option<limits::Reservation>,
    ) {
        let direct = groups
            .iter()
            .flat_map(|g| g.target_node_ids.iter().cloned())
            .collect::<BTreeSet<_>>();
        let mut direct = direct;
        let retry = direct
            .iter()
            .filter(|t| !fanout.has_direct_call(t))
            .cloned()
            .collect();
        let supporting = direct
            .iter()
            .filter(|t| holders.carries_content_to(t))
            .cloned()
            .collect();
        let missing = holders
            .unconfirmed(&BTreeSet::new())
            .into_iter()
            .collect::<BTreeSet<_>>();
        let confirmed = holders.write.holders.len() - missing.len();
        direct.retain(|t| fanout.has_direct_call(t));
        self.phase = Phase::Waiting(Box::new(DirectRound {
            needed: holders.write.min_commit_replicas.saturating_sub(confirmed),
            write: holders.write.clone(),
            missing,
            direct,
            _reservation: reservation,
            supporting,
            interval,
            hedge_at: None,
            routed: Default::default(),
            routed_bodies: Default::default(),
            last_upload: Default::default(),
            hedge: Default::default(),
            retry,
            requirement: requirement.clone(),
            groups,
            outside,
            fanout: std::sync::Mutex::new(fanout),
            replies: Default::default(),
        }));
    }

    pub(super) fn take_grant(&mut self) -> Option<limits::Reservation> {
        if !matches!(self.phase, Phase::Granted(_)) {
            return None;
        }
        let Phase::Granted(lease) = std::mem::take(&mut self.phase) else {
            unreachable!()
        };
        Some(lease)
    }

    pub(super) fn take_answers(&mut self) -> Option<Box<DirectRound>> {
        if !matches!(self.phase, Phase::Answered(_)) {
            return None;
        }
        let Phase::Answered(round) = std::mem::take(&mut self.phase) else {
            unreachable!()
        };
        Some(round)
    }
}

impl DirectRound {
    /// Only a change of this assignment gives the waiter work. Re-entry
    /// recomputes the full requirement under current admission.
    fn authority_changed(&self, snapshot: &crate::DfsConfigurationSnapshot) -> bool {
        let Some(probe) = self
            .groups
            .first()
            .and_then(|g| g.command.authority_probe.as_ref())
        else {
            return false;
        };
        let Some(entries) =
            snapshot.entries(crate::metadata_authority_runtime::DFS_METADATA_AUTHORITY_PREFIX)
        else {
            return false;
        };
        let shard = &probe.expected_shard;
        let current = crate::metadata_replica_context_from_authority_entries(
            entries,
            &shard.primary_node_id,
            &shard.file_system_id,
            &DfsMetadataShardId::new(shard.shard_id.clone()),
        );
        match current {
            Ok(Some(context)) => {
                context.shard != *shard
                    || context.pending_membership_handoff.is_some()
                    || matches!(&self.requirement, DfsMetadataCommitRequirement::WriteSet { write_set, .. } if context.write_set.as_ref() != Some(write_set))
            }
            Ok(None) => true,
            Err(_) => false,
        }
    }

    fn command(&self, target: &NodeId) -> Option<&DfsMetadataJournalBatchCommand> {
        self.groups
            .iter()
            .find(|g| g.target_node_ids.contains(target))
            .map(|g| &g.command)
    }

    fn complete(&self) -> bool {
        if self.groups.iter().any(|g| {
            g.target_node_ids
                .iter()
                .any(|t| !self.replies.contains_key(t))
        }) {
            return false;
        }
        self.outside.values().all(|ask| ask.reply.is_some()) || self.enough_content()
    }

    fn enough_content(&self) -> bool {
        let members = self
            .replies
            .iter()
            .filter(|(peer, reply)| {
                self.missing.contains(*peer)
                    && self.supporting.contains(*peer)
                    && !reply.holder_content_missing
                    && matches!(reply.result, DfsMetadataJournalBatchResult::Applied)
            })
            .count();
        members
            + self
                .outside
                .values()
                .filter(|ask| {
                    ask.reply.as_ref().is_some_and(|r| {
                        matches!(
                            r.result,
                            DfsBlobTransferResult::Committed { .. }
                                | DfsBlobTransferResult::Durable { .. }
                        )
                    })
                })
                .count()
            >= self.needed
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
                } else if !self.routed.contains_key(&peer) && !self.routed_bodies.contains(&peer) {
                    self.retry.insert(peer);
                }
            }
            DfsMetadataAuthorityFanoutEvent::Routed {
                target_node_id: peer,
                result,
            } => {
                let command = self.routed.remove(&peer);
                let hedge = self.hedge.remove(&peer);
                let primary = self
                    .groups
                    .first()
                    .and_then(|g| g.command.source_node_id.as_ref());
                let message = result
                    .ok()
                    .and_then(|mut messages| (messages.len() == 1).then(|| messages.pop().unwrap()))
                    .filter(|m| m.source_node_id == peer && Some(&m.target_node_id) == primary);
                match (command, message.map(|m| m.message)) {
                    (None, Some(DfsNetworkMessage::StageBlobResponse(reply))) => {
                        if let Some(ask) = self.outside.get_mut(&peer)
                            && peer == reply.replica_node_id
                            && ask.request_id == reply.request_id
                            && ask.generation == reply.receipt_generation
                            && self.write.intent_id == reply.intent_id
                            && self.write.object_id == reply.object_id
                            && self.write.file_system_id == reply.file_system_id
                            && self.write.version == reply.version
                            && match &reply.result {
                                DfsBlobTransferResult::Durable { content_hash }
                                | DfsBlobTransferResult::Committed { content_hash } => {
                                    *content_hash == self.write.content_hash
                                }
                                DfsBlobTransferResult::Rejected { .. } => true,
                            }
                        {
                            ask.reply = Some(reply);
                        }
                    }
                    (Some(cmd), Some(DfsNetworkMessage::MetadataJournalBatchResponse(reply))) => {
                        let disposition = metadata_authority_direct_reply(&cmd, &reply);
                        let acknowledged =
                            matches!(disposition, MetadataAuthorityDirectReply::Acknowledged);
                        let refused = matches!(disposition, MetadataAuthorityDirectReply::Rejected)
                            && (reply.refusing_member_record().is_some()
                                || reply.result.rejection_code()
                                    == Some(DfsMetadataRejectionCode::EpochAlignmentRequired));
                        // An empty hedge may find the prepare before the
                        // direct body installs its content. Keep that call
                        // and its byte progress when W still needs it.
                        let missing = reply.holder_content_missing
                            && self.missing.contains(&peer)
                            && self.supporting.contains(&peer)
                            && !self.enough_content();
                        if (acknowledged && (!missing || hedge.is_none()))
                            || refused
                            || (hedge.is_none()
                                && !matches!(
                                    disposition,
                                    MetadataAuthorityDirectReply::Unconfirmed
                                )
                                && !self.direct.contains(&peer))
                        {
                            self.direct.remove(&peer);
                            self.routed.insert(peer.clone(), cmd);
                            self.replies.insert(peer, reply);
                        } else if let Some(previous) = hedge
                            && (!self.direct.contains(&peer)
                                || metadata_authority_upload_stalled(
                                    previous,
                                    self.fanout.get_mut().unwrap().direct_upload_bytes(&peer),
                                ))
                        {
                            self.retry.insert(peer);
                        }
                    }
                    // Direct delivery can end before the empty confirmation
                    // returns. Losing both still leaves the routed body.
                    (Some(_), _) if hedge.is_some() && !self.direct.contains(&peer) => {
                        self.retry.insert(peer);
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
            || self.write != holders.write
            || !self
                .outside
                .keys()
                .all(|node| holders.outside.contains(node))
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

    /// A negative answer has the same correlation checks as a positive
    /// one. Pass the member's actual refusal to the existing keeper.
    pub(super) fn rejections(
        &self,
        rejected: &mut BTreeSet<NodeId>,
        refusals: &mut BTreeMap<NodeId, crate::DfsMetadataMemberRecordView>,
        unaligned: &mut BTreeSet<NodeId>,
    ) {
        for (peer, reply) in &self.replies {
            let Some(cmd) = self
                .routed
                .get(peer)
                .filter(|cmd| cmd.request_id == reply.request_id)
                .or_else(|| self.command(peer))
            else {
                continue;
            };
            if !matches!(
                metadata_authority_direct_reply(cmd, reply),
                MetadataAuthorityDirectReply::Rejected
            ) {
                continue;
            }
            if let Some(record) = reply.refusing_member_record() {
                refusals.insert(peer.clone(), record.clone());
            }
            if reply.result.rejection_code()
                == Some(DfsMetadataRejectionCode::EpochAlignmentRequired)
            {
                unaligned.insert(peer.clone());
            }
            rejected.insert(peer.clone());
        }
    }

    /// Create routed calls through the service. Send a body on failure or
    /// confirmed lack of upload progress. A slow direct call stays live.
    pub(super) fn continue_calls<T: DfsMessageTransport>(
        &mut self,
        service: &mut NetworkedDfsService<T>,
    ) -> bool {
        let full = std::mem::take(&mut self.retry);
        let mut peers = full.clone();
        if self.hedge_at.is_some_and(|due| Instant::now() >= due) {
            peers.extend(self.direct.iter().cloned());
            self.interval = metadata_authority_next_resend_interval(self.interval);
            self.hedge_at = Some(Instant::now() + self.interval);
        }
        for peer in peers {
            if self.routed.contains_key(&peer)
                || self.replies.contains_key(&peer)
                || self.routed_bodies.contains(&peer)
            {
                continue;
            }
            let Some(original) = self.command(&peer) else {
                continue;
            };
            let mut command = if full.contains(&peer) {
                let body = original.clone();
                self.routed_bodies.insert(peer.clone());
                body
            } else {
                let empty = metadata_authority_hedge_command(original);
                let progress = self.fanout.get_mut().unwrap().direct_upload_bytes(&peer);
                let prior = progress.and_then(|n| self.last_upload.insert(peer.clone(), n));
                self.hedge.insert(peer.clone(), prior);
                empty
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
    ) {
        for (node, ask) in &self.outside {
            if let Some(reply) = &ask.reply
                && service
                    .ensure_stage_response_matches_pending(reply, &round.write.content_hash)
                    .is_ok()
                && matches!(
                    service.record_holder_confirmation_answer(reply.clone()),
                    Ok(Some(NetworkedDfsServiceEvent::BlobStaged { .. }))
                )
            {
                round.confirm_outside(node);
            }
            ask.retire(service, &round.write.intent_id, node);
        }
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

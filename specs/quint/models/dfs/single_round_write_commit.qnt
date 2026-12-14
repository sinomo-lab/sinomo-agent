/// Single-round replicated write commit (docs/plans/dfs-single-round-write-commit.md).
///
/// One write whose content W is 1 or 2, on a shard whose write set is the
/// primary and one member. The primary stores the content, appends a prepared
/// change that names its holders before the others have answered, and sends
/// content and frames in one exchange. The change names the primary and,
/// besides it, the write-set member, a node outside the write set, or both, so
/// it may name more holders than W. The model covers the commit point, the
/// receipts a commit records, a receipt recorded after the commit, success
/// reported before the journal is durable, a crash of the primary between any
/// two steps, its restart, and takeover by the member.
///
/// The commit point is every write-set member's acknowledgement and W confirmed
/// named holders; it does not wait for the remaining named holders. The member
/// acknowledges the prepared change it durably holds whether or not it holds
/// the content, and its acknowledgement says which: it counts for the write
/// set either way and as a holder only when it says so. Whoever commits counts
/// itself only while its own store holds the content. A commit records a
/// receipt for each holder it confirmed and leaves the others without one: its
/// record carries them as unconfirmed.
///
/// A holder that the commit left out and that confirms afterwards gets its
/// receipt from the serving primary alone, with no acknowledgement from the
/// member. The primary applies that receipt at once; it becomes durable with
/// the journal and reaches the member by ordinary replication, behind the
/// commit record. A receipt that is lost with its primary, or that a successor
/// never received, leaves its holder without one until it confirms again.
///
/// The frames can reach a named member without the content: a restarted
/// primary re-sends the prepared change alone, and a member may persist the
/// frames of the exchange without storing its content. The content reaches it
/// later with the exchange, which a recovering primary makes for a member that
/// said it lacks the content, or with a caller's retry once the member itself
/// serves. A member that takes over before that is a named holder without the
/// content.
///
/// Storage damage, how repair schedules the transfer that brings the content
/// to a holder a commit left out, the return of a replaced primary, holder
/// substitution through a superseding change, content larger than one message,
/// W above two and write sets above two members are outside this model.
/// Message loss is represented by a message that is never delivered.
module dfs_single_round_write_commit {
  type Node = Primary | Member | Outside
  /// A set of the three nodes, kept as one flag per node so that the symbolic
  /// check carries no set of nodes.
  type Nodes = { primary: bool, member: bool, outside: bool }
  /// Negative controls. Every invariant is stated for Sound.
  type Mode = Sound | CommitWithoutHolder | CountAcknowledgementAsContent | AbortAfterSend
    | RecordUnconfirmedReceipt | SelfConfirmWithoutContent | RecordLateReceiptWithoutConfirmation
  type Event = Initialized | ContentStored | ChangePrepared | ExchangeSent | ChangeResent
    | MemberStored | MemberStoredContent | MemberStoredFrames | MemberAcknowledged | MemberAcknowledgedWithoutContent
    | OutsideStored | OutsideConfirmed
    | CommittedByPrimary | LateReceiptRecorded | JournalPersisted | JournalReplicated
    | AbortedLocally | PrimaryCrashed | PrimaryRestarted | MemberTookOver
    | SuccessorStoredContent | CommittedBySuccessor | LateReceiptRecordedBySuccessor

  type State = {
    mode: Mode,
    // Content holders a commit needs.
    w: int,
    // The holders the prepared change names: the primary and the member, the
    // outside node, or both.
    holders: Nodes,
    // Durable state.
    primaryContent: bool, primaryPrepare: bool, primaryCommitRecord: bool,
    memberFrames: bool, memberContent: bool, outsideContent: bool,
    aborted: bool,
    // The receipts of the version in the serving node's tables. The prepared
    // change records the primary's, a commit writes its set atomically, and a
    // late receipt adds one named holder that the commit left out.
    receipts: Nodes,
    // The receipts the commit in the serving node's journal recorded; empty
    // while that journal holds no commit.
    commitReceipts: Nodes,
    // The late receipts that are durable in the primary's journal, and what
    // ordinary replication has carried to the member: the commit record and
    // the late receipts behind it.
    lateDurable: Nodes,
    memberCommitRecord: bool, memberLate: Nodes,
    // Messages that exist; one that is never delivered is lost. The exchange
    // carries the frames and, for a member the change names, the content. The
    // re-send carries the frames alone.
    memberMessage: bool, memberResend: bool, outsideMessage: bool,
    // Whether the primary started with the prepared change already in its
    // journal, and what it has collected since it last started. The member's
    // latest acknowledgement stated its content or not, and it has or has not
    // acknowledged without the content since.
    recovering: bool,
    collecting: bool, memberAcknowledged: bool, memberStated: bool, memberLacked: bool,
    outsideConfirmed: bool, applied: bool,
    serving: Node, primaryUp: bool,
    success: bool,
    committedByPrimary: bool, committedBySuccessor: bool, recommitted: bool,
    // A crash took a late receipt that was applied but not yet durable.
    lateLost: bool,
    crashes: int, last: Event,
  }

  pure def nodes(p: bool, m: bool, o: bool): Nodes = { primary: p, member: m, outside: o }
  pure val nobody: Nodes = nodes(false, false, false)
  pure val primaryOnly: Nodes = nodes(true, false, false)
  pure val memberOnly: Nodes = nodes(false, true, false)
  pure val outsideOnly: Nodes = nodes(false, false, true)
  pure val primaryAndMember: Nodes = nodes(true, true, false)
  pure val primaryAndOutside: Nodes = nodes(true, false, true)
  pure val everyNode: Nodes = nodes(true, true, true)
  pure def count(a: Nodes): int =
    (if (a.primary) 1 else 0) + (if (a.member) 1 else 0) + (if (a.outside) 1 else 0)
  pure def join(a: Nodes, b: Nodes): Nodes =
    nodes(a.primary or b.primary, a.member or b.member, a.outside or b.outside)
  pure def meet(a: Nodes, b: Nodes): Nodes =
    nodes(a.primary and b.primary, a.member and b.member, a.outside and b.outside)
  pure def without(a: Nodes, b: Nodes): Nodes =
    nodes(a.primary and not(b.primary), a.member and not(b.member), a.outside and not(b.outside))
  pure def within(a: Nodes, b: Nodes): bool = without(a, b) == nobody

  pure def initial(mode: Mode, w: int, holders: Nodes): State = {
    mode: mode, w: w, holders: holders,
    primaryContent: false, primaryPrepare: false, primaryCommitRecord: false,
    memberFrames: false, memberContent: false, outsideContent: false,
    aborted: false, receipts: nobody, commitReceipts: nobody,
    lateDurable: nobody, memberCommitRecord: false, memberLate: nobody,
    memberMessage: false, memberResend: false, outsideMessage: false,
    recovering: false, collecting: false, memberAcknowledged: false, memberStated: false,
    memberLacked: false, outsideConfirmed: false, applied: false,
    serving: Primary, primaryUp: true, success: false,
    committedByPrimary: false, committedBySuccessor: false, recommitted: false,
    lateLost: false, crashes: 0, last: Initialized,
  }
  var s: State

  /// The named holders that durably hold the content.
  pure def holdersWithContent(x: State): Nodes =
    x.holders.meet(nodes(x.primaryContent, x.memberContent, x.outsideContent))
  pure def primaryServes(x: State): bool = x.serving == Primary and x.primaryUp
  pure def sentToAnyParticipant(x: State): bool =
    x.memberMessage or x.memberResend or x.outsideMessage
  /// The member is a named holder that does not hold the content.
  pure def memberLacksContent(x: State): bool = x.holders.member and not(x.memberContent)
  /// The serving node's journal holds the prepared change, and a commit of it.
  pure def servingHoldsPrepare(x: State): bool =
    if (x.serving == Primary) x.primaryPrepare else x.memberFrames
  pure def commitRecordedAtServing(x: State): bool =
    if (x.serving == Primary) x.applied or x.primaryCommitRecord
    else x.memberCommitRecord or x.committedBySuccessor
  /// The serving primary counts itself while its own store holds the content,
  /// the member by an acknowledgement that stated its content and the outside
  /// holder by its confirmation.
  pure def confirmedAtPrimary(x: State): Nodes = x.holders.meet(nodes(
    x.primaryContent,
    x.memberAcknowledged and (x.memberStated or x.mode == CountAcknowledgementAsContent),
    x.outsideConfirmed,
  ))
  /// A successor relies on the prepared change for the old primary's holding,
  /// which stored the content before it prepared. It counts itself only while
  /// its own store holds the content and asks a holder outside the write set.
  pure def confirmedAtSuccessor(x: State): Nodes = x.holders.meet(nodes(
    true,
    x.memberContent or x.mode == SelfConfirmWithoutContent,
    x.outsideConfirmed,
  ))
  pure def reachesW(x: State, confirmed: Nodes): bool =
    confirmed.count() >= x.w or x.mode == CommitWithoutHolder
  /// Evidence recovered for one particular two-holder prepare. The
  /// member's metadata acknowledgement alone contributes no content.
  pure def memberRoundAtW(w: int, successor: bool, prepared: bool,
                          acknowledged: bool, stored: bool): bool = {
    val body = initial(Sound, w, primaryAndMember)
      .with("primaryContent", prepared)
      .with("memberContent", stored)
      .with("memberAcknowledged", acknowledged)
      .with("memberStated", stored)
    prepared and acknowledged and reachesW(body,
      if (successor) confirmedAtSuccessor(body) else confirmedAtPrimary(body))
  }

  /// The receipts a commit records: one for each named holder it confirmed.
  pure def recordedBy(x: State, confirmed: Nodes): Nodes =
    if (x.mode == RecordUnconfirmedReceipt) x.holders else confirmed
  /// The named holders without a receipt.
  pure def unconfirmedHolders(x: State): Nodes = x.holders.without(x.receipts)
  /// The named holders a late receipt may be recorded for: the ones without a
  /// receipt that have confirmed to the serving node.
  pure def lateHolders(x: State, confirmed: Nodes): Nodes =
    if (x.mode == RecordLateReceiptWithoutConfirmation) unconfirmedHolders(x)
    else unconfirmedHolders(x).meet(confirmed)

  action init = {
    nondet mode = Set(
      Sound, CommitWithoutHolder, CountAcknowledgementAsContent, AbortAfterSend,
      RecordUnconfirmedReceipt, SelfConfirmWithoutContent, RecordLateReceiptWithoutConfirmation,
    ).oneOf()
    nondet w = Set(1, 2).oneOf()
    nondet holders = Set(primaryAndMember, primaryAndOutside, everyNode).oneOf()
    s' = initial(mode, w, holders)
  }
  action storeContent = all {
    primaryServes(s), not(s.aborted), not(s.primaryContent),
    s' = s.with("primaryContent", true).with("last", ContentStored),
  }
  action prepare = all {
    primaryServes(s), not(s.aborted), s.primaryContent, not(s.primaryPrepare),
    s' = s.with("primaryPrepare", true).with("receipts", primaryOnly)
      .with("last", ChangePrepared),
  }
  /// The single exchange: the member gets the frames, together with the content
  /// when the change names it, and a named outside holder gets the content. The
  /// primary that prepared the change makes it; a recovering one makes it for a
  /// member that said it lacks the content.
  action send = all {
    primaryServes(s), not(s.aborted), s.primaryPrepare, not(s.memberMessage),
    if (s.recovering) s.memberLacked else not(s.collecting),
    s' = s.with("collecting", true).with("memberMessage", true)
      .with("outsideMessage", s.outsideMessage or s.holders.outside)
      .with("last", ExchangeSent),
  }
  /// A restarted primary re-sends the change it still holds. The member's
  /// message carries the frames without the content; a named outside holder is
  /// asked again and sent the content.
  action resend = all {
    primaryServes(s), not(s.aborted), s.recovering, not(s.collecting),
    s' = s.with("collecting", true).with("memberResend", true)
      .with("outsideMessage", s.outsideMessage or s.holders.outside)
      .with("last", ChangeResent),
  }
  action abortLocally = all {
    primaryServes(s), not(s.aborted), not(s.applied), not(s.success),
    not(sentToAnyParticipant(s)) or s.mode == AbortAfterSend,
    s' = s.with("aborted", true).with("collecting", false).with("last", AbortedLocally),
  }
  /// Content can finish before the frames in the same exchange. A crash at
  /// this point leaves durable content and no prepared-change acknowledgement.
  action memberStoresContent = all {
    s.serving == Primary, s.memberMessage, s.holders.member,
    not(s.memberFrames), not(s.memberContent),
    s' = s.with("memberContent", true).with("last", MemberStoredContent),
  }
  /// The exchange finishes, including its remaining side if one write
  /// already became durable. The member takes nothing from a replaced primary.
  action memberStores = all {
    s.serving == Primary, s.memberMessage,
    not(s.memberFrames) or memberLacksContent(s),
    s' = s.with("memberFrames", true)
      .with("memberContent", s.holders.member).with("last", MemberStored),
  }
  /// The frames arrive without the content: the re-sent change carries none,
  /// and a named member may persist the frames of the exchange without storing
  /// its content.
  action memberStoresFrames = all {
    s.serving == Primary,
    s.memberResend or (s.memberMessage and s.holders.member), not(s.memberFrames),
    s' = s.with("memberFrames", true).with("last", MemberStoredFrames),
  }
  /// The member acknowledges the prepared change it durably holds and says
  /// whether it holds the content the change names it for. Having said that it
  /// lacks the content, it answers again once the content has reached it.
  action memberAcknowledges = all {
    primaryServes(s), s.collecting, s.memberFrames,
    not(s.memberAcknowledged) or (s.memberLacked and not(s.memberStated) and s.memberContent),
    s' = s.with("memberAcknowledged", true)
      .with("memberStated", s.holders.member and s.memberContent)
      .with("memberLacked", s.memberLacked or memberLacksContent(s))
      .with("last",
        if (memberLacksContent(s)) MemberAcknowledgedWithoutContent else MemberAcknowledged),
  }
  action outsideStores = all {
    s.outsideMessage, not(s.outsideContent),
    s' = s.with("outsideContent", true).with("last", OutsideStored),
  }
  /// Answers whichever primary serves: the original one that is collecting, or
  /// a successor that asks.
  action outsideConfirms = all {
    s.holders.outside, s.outsideContent, not(s.outsideConfirmed),
    (primaryServes(s) and s.collecting) or (s.serving == Member and s.memberFrames),
    s' = s.with("outsideConfirmed", true).with("last", OutsideConfirmed),
  }
  action commitAtPrimary = {
    val recorded = recordedBy(s, confirmedAtPrimary(s))
    all {
      primaryServes(s), not(s.aborted), s.collecting, s.primaryPrepare, not(s.applied),
      s.memberAcknowledged, reachesW(s, confirmedAtPrimary(s)),
      s' = s.with("applied", true).with("success", true).with("committedByPrimary", true)
        .with("receipts", recorded).with("commitReceipts", recorded)
        .with("recommitted", s.recommitted or s.committedByPrimary)
        .with("last", CommittedByPrimary),
    }
  }
  /// A named holder that the commit left without a receipt has confirmed
  /// since. The primary records its receipt alone and applies it at once.
  action recordLateReceipt = {
    val late = lateHolders(s, confirmedAtPrimary(s))
    all {
      primaryServes(s), s.applied, late != nobody,
      s' = s.with("receipts", s.receipts.join(late)).with("last", LateReceiptRecorded),
    }
  }
  /// The primary's journal becomes durable through its head: the commit record
  /// and the late receipts recorded behind it.
  action persistJournal = {
    val late = s.receipts.without(s.commitReceipts)
    all {
      primaryServes(s), s.applied,
      not(s.primaryCommitRecord) or s.lateDurable != late,
      s' = s.with("primaryCommitRecord", true).with("lateDurable", late)
        .with("last", JournalPersisted),
    }
  }
  /// Ordinary replication carries the primary's durable journal to the member:
  /// the commit record and the late receipts behind it.
  action replicateJournal = all {
    primaryServes(s), s.primaryCommitRecord, s.memberFrames,
    not(s.memberCommitRecord) or s.memberLate != s.lateDurable,
    s' = s.with("memberCommitRecord", true).with("memberLate", s.lateDurable)
      .with("last", JournalReplicated),
  }
  /// What is applied but not durable is lost: a commit with the receipts it
  /// recorded, or the late receipts behind a durable commit record. The
  /// prepared change keeps the primary's receipt.
  action crashPrimary = all {
    primaryServes(s), s.crashes < 2,
    s' = s.with("primaryUp", false).with("recovering", false).with("collecting", false)
      .with("memberAcknowledged", false).with("memberStated", false).with("memberLacked", false)
      .with("outsideConfirmed", false).with("applied", false)
      .with("receipts",
        if (s.primaryCommitRecord) s.commitReceipts.join(s.lateDurable)
        else if (s.primaryPrepare) primaryOnly else nobody)
      .with("commitReceipts", if (s.primaryCommitRecord) s.commitReceipts else nobody)
      .with("lateLost", s.lateLost or (s.primaryCommitRecord
        and s.receipts != s.commitReceipts.join(s.lateDurable)))
      .with("crashes", s.crashes + 1).with("last", PrimaryCrashed),
  }
  action restartPrimary = all {
    s.serving == Primary, not(s.primaryUp),
    s' = s.with("primaryUp", true).with("recovering", s.primaryPrepare)
      .with("applied", s.primaryCommitRecord).with("last", PrimaryRestarted),
  }
  /// The member serves from its own journal: the commit record and late
  /// receipts that replication carried to it, or the prepared change alone.
  action memberTakesOver = all {
    s.serving == Primary, not(s.primaryUp),
    s' = s.with("serving", Member).with("outsideConfirmed", false)
      .with("receipts",
        if (s.memberCommitRecord) s.commitReceipts.join(s.memberLate)
        else if (s.memberFrames) primaryOnly else nobody)
      .with("commitReceipts", if (s.memberCommitRecord) s.commitReceipts else nobody)
      .with("last", MemberTookOver),
  }
  /// A caller's retry supplies the bytes to a serving member that the change
  /// names.
  action successorStoresContent = all {
    s.serving == Member, s.memberFrames, memberLacksContent(s),
    s' = s.with("memberContent", true).with("last", SuccessorStoredContent),
  }
  action commitAtSuccessor = {
    val recorded = recordedBy(s, confirmedAtSuccessor(s))
    all {
      s.serving == Member, s.memberFrames, not(s.memberCommitRecord),
      not(s.committedBySuccessor),
      not(s.aborted) or s.mode == AbortAfterSend,
      reachesW(s, confirmedAtSuccessor(s)),
      s' = s.with("committedBySuccessor", true).with("success", true)
        .with("receipts", recorded).with("commitReceipts", recorded)
        .with("last", CommittedBySuccessor),
    }
  }
  /// The successor records a late receipt as a primary does, for a holder that
  /// confirms to it: itself once its own store holds the content, or the
  /// outside holder it asked.
  action recordLateReceiptAtSuccessor = {
    val late = lateHolders(s, confirmedAtSuccessor(s))
    all {
      s.serving == Member, s.memberCommitRecord or s.committedBySuccessor, late != nobody,
      s' = s.with("receipts", s.receipts.join(late))
        .with("last", LateReceiptRecordedBySuccessor),
    }
  }
  action step = any {
    storeContent, prepare, send, resend, abortLocally, memberStores, memberStoresFrames, memberStoresContent,
    memberAcknowledges, outsideStores, outsideConfirms, commitAtPrimary, recordLateReceipt,
    persistJournal, replicateJournal, crashPrimary, restartPrimary, memberTakesOver,
    successorStoresContent, commitAtSuccessor, recordLateReceiptAtSuccessor,
  }
  /// Coverage-only completion bias; every alternative is an unchanged step action.
  action progress = any {
    storeContent, prepare, send, resend, memberStores, memberStoresFrames, memberAcknowledges,
    outsideStores, outsideConfirms, commitAtPrimary, commitAtSuccessor,
  }
  /// Coverage-only schedule through unchanged step actions: the primary crashes
  /// on its prepared change, re-sends it after the restart and crashes again, so
  /// the member takes over with the frames alone.
  action framesOnlyTakeover =
    if (primaryServes(s)) {
      if (not(s.primaryPrepare) or (s.collecting and not(s.recovering))) progress
      else if (not(s.recovering)) crashPrimary
      else if (not(s.collecting)) resend
      else if (not(s.memberFrames)) memberStoresFrames
      else crashPrimary
    } else if (s.serving == Primary) {
      if (s.crashes < 2) restartPrimary else memberTakesOver
    } else if (s.holders.outside and not(s.outsideConfirmed)) {
      any { outsideStores, outsideConfirms }
    } else any { successorStoresContent, commitAtSuccessor, recordLateReceiptAtSuccessor }
  /// Coverage-only schedule through unchanged step actions: the primary commits
  /// as soon as it can, records the holders that confirm afterwards, and
  /// crashes with that receipt applied, durable or replicated, so the member
  /// takes over with whatever reached it.
  action lateReceiptTakeover =
    if (primaryServes(s)) {
      if (not(s.collecting)) progress
      else if (not(s.applied)) any {
        memberStores, memberStoresFrames, memberAcknowledges, commitAtPrimary,
      }
      else any {
        outsideStores, outsideConfirms, memberStores, memberAcknowledges, recordLateReceipt,
        persistJournal, replicateJournal, crashPrimary,
      }
    } else if (s.serving == Primary) {
      memberTakesOver
    } else any {
      outsideStores, outsideConfirms, successorStoresContent, commitAtSuccessor,
      recordLateReceiptAtSuccessor,
    }
  action coverageStep = any { step, progress, framesOnlyTakeover, lateReceiptTakeover }
}

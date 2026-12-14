# DFS single-round write commit

Status: partly implemented. A bounded protocol model covers the commit point,
the receipts a commit records, a receipt recorded after the commit, restart
and takeover for one write. The implementation performs the exchange, the
holder rules and the abort rule for writes whose content W is 1 or 2;
[Current behavior](#current-behavior) lists what it does and where it still
differs from these requirements. This plan
specifies the target protocol and its obligations. It does not certify an
implementation or authorize deployment.

A committed replicated write needs two things to be durable: the content on W
holders and the complete prepared change on every member of the shard's write
set. Both are independent of each other until the commit point, so one exchange
with each participant is enough. This plan removes every other wait from the
path between a write reaching its metadata primary and the caller's success.

It builds on the write set, takeover and prepared-change recovery defined in
[DFS abrupt-node-loss availability](dfs-abrupt-loss-availability.md) and changes
their rules in one place: requirement 7 lets a primary record a receipt
without the acknowledgement of its write set.

## Requirements

1. **One round.** A replicated write whose content fits one bounded message
   reaches every participant in a single parallel exchange: each content holder
   receives the bytes, each write-set member receives the prepared change, and
   a participant that is both receives them together. The primary waits for no
   participant before contacting another.
2. **Same commit point.** The visible version advances only when W named
   holders durably hold the content and every write-set member durably holds
   the complete prepared change. No participant's acknowledgement is assumed.
   A prepared change may name more holders than W; the commit waits for W of
   them and for no more.
3. **Acknowledged means decided.** Once those acknowledgements are in, the
   primary reports success. The commit record follows and is not waited for,
   as the write-set commit rule already allows. Nothing can afterwards abort or
   supersede that change with different effects.
4. **A named holder speaks for itself.** A prepared change names its content
   holders before they have answered. A node counts as a holder of that change
   only by its own statement that it durably holds the content, made with
   every answer including repeated ones. A write-set member acknowledges the
   prepared change it durably holds whether or not it holds the content, and
   its acknowledgement says which: the commit counts it for the write set
   either way and as a holder only when it says so.
5. **Recovery re-establishes the commit point.** Whoever commits a prepared
   change — the primary after a restart or a successor after takeover — first
   obtains the same evidence the original primary needed: every write-set
   member's acknowledgement and W named holders' confirmation. The committing
   node confirms itself only while its own content store holds the content. A
   prepared change without that evidence stays prepared.
6. **Committed receipts are facts.** A receipt or location that a commit
   records belongs to a holder that had confirmed its content when the commit
   was made. The commit record lists the named holders that had not, and
   applying it — on the primary, on every member, on replay and in recovery —
   records no receipt and no location for them, in the same step that makes
   the version visible. The metadata kernel counts W without them. A holder
   left out this way is a missing replica.
7. **A later receipt is a fact its primary records alone.** A named holder
   that confirms after the commit, and a replica that repair restores, gets
   its receipt and location from the primary without an acknowledgement
   round: the holder already durably holds the content, so the primary
   publishes the receipt, applies it and lets ordinary replication carry it
   to the write set. A receipt lost with its primary leaves the holder a
   missing replica again, which repair restores. Only receipts and the
   locations they add are published this way; a change that removes a copy or
   alters what is visible keeps the write-set commit rule, and a member that
   acknowledges such a change holds every earlier record of the journal.
8. **No new custody.** The design adds no intent record ahead of the prepared
   change, no per-write cluster-KV state and no second copy of the content.
   Bytes are stored once on each holder, and the journal still carries only
   their hash and size.
9. **Larger content keeps its transfer.** Content that does not fit the bounded
   message is transferred to its holders first, as it is now, and joins the
   same commit point.

## Current behavior

The implementation performs the exchange as follows:

- A primary uses the exchange for a write under a stable operation id whose
  content fits one message and is already stored on the primary, while every
  DFS metadata member of the cluster and every participant advertises the
  exchange, and while at least W of the holders it would name are ones the
  network layer does not report as having no path. A write whose content W is
  2 uses it when its caller waits for the commit. A write whose content W is 1
  uses it when it names a holder besides the primary and every DFS metadata
  member and participant also advertises the holder statement. Every other
  replicated write keeps the transfer it had: its content is staged on its
  holders before its change is prepared, or repaired onto them after its
  commit, and it joins the same commit point.
- The prepared change names every desired replica as a holder. It seals a
  receipt for each; a receipt sealed for a holder that has not answered
  carries an identity derived from its own slot, so whoever commits the
  change can tell a planned holder from one that confirmed before the change
  named it. A planned receipt is not recorded when the change is prepared.
- A write-set member that the change names gets the content in the same
  message as the journal frames, and a named holder outside the write set
  gets it in parallel. A member stores carried content only when it is the
  content the prepared change in that message names it a holder of, and only
  past the checks a staged transfer of the same content passes: the sender's
  authority over the shard, the version the write replaces, and no other
  content already recorded for the same version.
- A member that such a change names and that advertises the holder statement
  is asked for it: it acknowledges the change it durably holds, on every
  acknowledgement, and says when it lacks the content. The primary counts
  that acknowledgement for the write set alone. With W named holders
  confirmed it commits without that member; short of W it sends the content
  with the change again and takes the member's next answer. A member that
  does not advertise the statement is not asked for it and withholds its
  acknowledgement while it lacks the content, as does every member towards a
  sender that does not ask. A member acknowledges a change that names every
  holder after it confirmed from the frames alone.
- Whoever commits a change that names holders before they answer counts as
  confirmed the holders whose receipt the prepare recorded, itself only while
  its own content store holds the content, a named member by an
  acknowledgement that does not say it lacks the content, and a named holder
  outside the required members by its own answer. It sends the content to a holder that answers that it lacks it when
  it holds the content itself.
- The commit is made as soon as every required member has acknowledged and W
  named holders are confirmed. Its record lists the planned holders that are
  still unconfirmed, and the metadata kernel accepts it only while W named
  holders remain without them. Applying the commit records the receipts of
  the other planned holders and leaves the listed ones without a receipt or
  location.
- A receipt recorded outside a commit, for a holder a commit left out and for
  any other replica that repair restores, is published by the primary of a
  write-set shard alone once repair has confirmed the copy. The change carries
  that one receipt and, at most, its holder as a location of the unchanged
  current object row; the metadata kernel accepts no other change without the
  write set's acknowledgement and checks this one against the rows it holds
  when it commits. It is committed without an acknowledgement round, and
  ordinary replication carries its records to the members.
- With fewer than W confirmed holders the change stays prepared and its
  outcome is unknown. A request that waits at the primary runs the commit
  again when the primary's path to an unconfirmed named holder comes back,
  and a retry with the same operation id runs it at any time. A retry that
  carries the bytes supplies them to a primary that holds none.
- A write is aborted by its primary alone only while that run of the primary
  knows that no commit round of its prepared change has started. An abort that
  arrives later, or after a restart, resolves the change by committing it and
  answers with that commit.

It differs from these requirements in the following:

- The primary appends the commit record durably before it reports success.
  The journal certifies every frame it appends as durable before that frame
  can be replicated or applied, so a commit record that is applied but not
  yet durable has no representation.
- No superseding change substitutes another holder. A prepared change whose
  named holders cannot reach W keeps its rows reserved, and the write
  unfinished, until a named holder returns or a retry supplies the content.
- A primary that starts or takes over requests the recovery of the prepared
  changes it holds and serves reads meanwhile, so a read can observe the
  version before a change that the lost primary acknowledged.
- A write whose content W is above 2 does not use the exchange.
- A named holder that answers the exchange after the commit is recorded only
  once repair has asked it again.
- On a shard that every replica must acknowledge, a receipt recorded outside
  a commit keeps that acknowledgement round.
- A change of the staged transfer, which names every holder after it
  confirmed, commits on those recorded receipts. The committing node does not
  check its own copy again before that commit; a copy it lost since is found
  afterwards and becomes repair work.

These existing properties support the design:

- The prepared change is immutable, covered by one digest, and already carries
  its content holders with the receipt generations the primary planned.
- The same content check runs when the change is prepared, when it commits and
  on every member that validates it.
- Before success, the complete prepared change is durable on every write-set
  member, so any member can finish it.
- Recovery always tries to commit a prepared change and reports an unknown
  outcome, never a failure, for one a successor could still complete.
- The stage message already carries the content, the object and the write's
  identity, and its receiver already returns a durable confirmation.

## Design

### The exchange

The primary names every desired replica as a content holder, stores the
content itself and appends the prepared change naming them all. It then sends,
in parallel:

- to a write-set member that is also a named holder, the content and the
  journal frames in one message;
- to a write-set member that is not a holder, the journal frames;
- to a named holder outside the write set, the content.

A member validates the holder and the complete journal prefix. When storage
latency warrants a second worker, it may persist the content alongside a
fresh prepare, alone or preceded by one fresh commit. For a pair, the
writer must verify that the earlier write belongs to the same epoch and
reserves no row for the new holder's object. Other catch-up batches and
repeated frames use serial persistence. Both operations finish before the
member answers.
The acknowledgement identifies the durable prepared change and, where it names
the member a holder, says whether the member durably holds the content. The
primary counts the acknowledgement for the write set and the statement as the
member's content confirmation. A holder outside the write set answers with the durable
confirmation it returns today.

### Commit and reply

The primary commits when every write-set member at the current generation has
acknowledged and W named holders, itself included, have confirmed, under the
write-set floor rule. It does not wait for the remaining named holders. The
commit record lists the named holders that had not confirmed; no receipt and
no location is recorded for them at that commit. One of them that answers
afterwards is recorded as requirement 7 states, and repair restores the copy
of one that never does. It applies
the commit, reports success and appends the commit record without waiting for
it to be durable. Members learn of the commit through ordinary replication, as
they do now.

A read at the primary observes the committed version from the moment success is
reported. A primary that starts or takes over serves no read or write of an
object while it holds a prepared change for it that the write set may have
acknowledged; it finishes that change first.

### Recovery and takeover

Recovery keeps its shape: the committing primary sends the prepared change to
the write set again and commits on their acknowledgements. Requirement 4 makes
each repeated acknowledgement state the member's holding again.

A successor needs no answer from the primary it replaced. That primary stored
the content before it prepared the change, so the prepared change itself is the
evidence of its holding, as a recorded receipt is today. The successor checks
its own holding locally, counting itself only while its own content store
holds the content, and asks only the remaining named holders, which are the
ones outside the write set. A change the old primary acknowledged is
therefore committed by any member that takes over, without the old primary and
without a second content transfer.

When fewer than W named holders confirm, the change stays prepared. It commits
when a named holder the network had lost becomes reachable again and confirms,
or when the caller's retry with the same operation id supplies the bytes
again. The recovering primary never commits on receipts it has not confirmed,
and it never substitutes a holder inside the same prepared change.

### Holder failure

A named holder that cannot store the content, or cannot be reached, is left out
of the commit when W others confirm; a write-set member among them still
acknowledges the change it holds. With fewer than W confirmed holders the
change stays prepared. Substituting a reachable admitted holder publishes a new prepared
change that supersedes the first, with the same operation identity, through the
resolution recovery already uses. Substitution therefore costs an additional
exchange and happens only when a planned holder fails.

### Abort

A write is aborted locally only before its prepared change has been sent to any
participant. After that, it is resolved by commit or by a superseding prepared
change, never by a local decision.

## Obligations

- Requirement 2 holds on every path that makes a version visible, including
  recovery, takeover and a caller retry.
- Requirement 6 holds on every node that applies a commit: the commit record
  alone decides which named holders it records.
- A member states that it holds the content only while it durably does: a
  commit cannot count a member that is later found without the content it was
  named for, short of storage damage, which repair handles as it does today.
- Requirement 7 holds for every receipt recorded outside a commit: its holder
  had confirmed the content, and losing the record changes no visible version
  and removes no copy.
- An acknowledged change is committed by every primary that serves afterwards,
  with the same effects and caller identity.
- A change that was never acknowledged may commit later or be superseded; the
  caller observes an unknown outcome and resolves it with the same operation id.
- The write-set floor is evaluated at the commit point, not when the prepared
  change is built.

## Validation

The `dfs-single-round-write-commit` model covers one write whose content W is
1 or 2, on a two-member write set, that names two or three holders inside and
outside it: the commit point, a commit that leaves an unconfirmed named holder
without a receipt, a member that acknowledges the change and says that it
lacks the content, a receipt that the primary records alone after the commit
and that is lost before it is durable or never reaches a successor, frames
that reach a named member without the content, success before the commit
record is durable, a crash between any two steps, restart, takeover by a
member with or without the content, and negative controls that commit without
holder confirmation, count an acknowledgement that stated no content as a
confirmation, abort after sending, record a receipt for an unconfirmed holder
at the commit or after it, and let the committing node confirm itself without
the content. The
[formal verification reference](../formal/cluster-verification.md) describes
its invariants and witnesses. The transfer by which repair brings the content
to a holder a commit left out, the return of a replaced primary, holder
substitution, W above two and write sets above two members are not modelled
yet. Further
checks stay within the deep-tier time budget by isolating one concern each:

- the prepared change naming holders that have not confirmed, with the commit
  point requiring their confirmation;
- a crash of the primary between any two acknowledgements, followed by restart
  and by takeover, with recovery confirming holders;
- success reported before the commit record is durable, followed by a crash,
  with every later primary committing the same change;
- a receipt recorded after the commit, followed by a crash before it is
  durable and by takeover with and without it;
- a failed holder superseded by a substitute;
- negative controls that commit without holder confirmation, count an
  acknowledgement without content as a confirmation, record a receipt for a
  holder that has not confirmed, and abort after sending.

Implementation tests then cover the same cases against the native runtime, and
the Docker write matrix measures both replication policies on storage that
does not serialize the nodes' durable writes and on durable storage.

## Not part of this plan

The primary still makes its own prepared change durable before it sends it.
Sending first would let a member hold a change the primary lost in a crash, and
a restarted primary would then need to adopt its members' longer history before
serving. That is a change to restart and alignment rules and is left to a
separate plan.

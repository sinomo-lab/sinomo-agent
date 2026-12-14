# DFS concurrent writes within a shard

Proposed. Two writes to unrelated files should be able to finish in either
order, even when the same metadata primary serves both. Keep one ordered
journal per shard while independent requests store content and exchange
replica acknowledgements in parallel.

**Decisive test.** Start write A alone. After a required member has persisted
A's prepare and released its writer, withhold its acknowledgement of A,
including replies to retries, alternate routes and recovery probes. Start B
on another file in the same shard. Let the same member answer B. B must
commit, return its own receipt and be readable while A remains unresolved.
Release the reply and resolve A exactly once. In the negative control, also
withhold the member's acknowledgement of B. B must remain pending. Use real
receiver and publication barriers so neither test depends on a timeout.

## Requirements

1. **Independent progress.** A slow write must not occupy the shard while
   waiting for content, peers, a retry or its caller. This applies even if B
   arrives after A has already started replication. Uncontended writes proceed
   immediately. Bound outstanding work by count and bytes, preserve fairness
   among conflicting requests and leave capacity for replies and recovery.
   Ordinary writes must not hold an exclusive lock on the entire node or
   content store across I/O. Serialize actual conflicts and appends to the
   same physical log. Keep lifecycle and topology fencing.
2. **One visible history.** Publish only at the responsible primary, under
   current authority. Preserve atomic namespace changes, base and path
   comparisons, read-after-success and file and directory sync barriers.
   Preparation alone never makes a new head visible.
3. **Independent evidence.** Each replicated write needs its complete
   prepared change on every required metadata member and W confirmed durable
   content copies. N is the desired replica count. Preserve placement
   constraints, retention, pins and repair. Another write's receipt, a
   planned holder or a higher journal sequence alone cannot establish W.
4. **Recoverable outcomes.** Preserve the caller, stable operation ID, original
   body and result through cancellation, retries, restart and takeover. No
   per-write cluster KV state, second outcome ledger or copy of the content
   for recovery. A surviving authority must be able to finish without the
   lost primary.

The [DFS consistency invariants](../dfs-architecture.md#consistency-invariants),
[write-set and takeover requirements](dfs-abrupt-loss-availability.md#requirements)
and [single-round write requirements](dfs-single-round-write-commit.md#requirements)
govern this work. The concurrency change keeps the implementation's durable
commit record before success. Reporting success earlier remains a separate
goal of the single-round plan. It requires its own recovery and read-fencing
proof. No phase here depends on weakening the reply boundary.

## What must still serialize

Derive conflicts from resolved objects, directory entries and transaction
predicates. Different path strings are insufficient evidence of independence.

| Concurrent operations | Required ordering |
|---|---|
| Overwrites of separate regular files | Share stable ancestor observations. Reserve each file's identity, base version and path binding independently. |
| Two names for the same inode, overlapping writes, append or truncate | Order changes to the same object, including append offsets. Recheck conditional writes against their original base. |
| Creates in one directory | Protect each name and account for the shared parent version, timestamps and counts. Distinct names can prepare bytes independently. |
| Rename, unlink, link or directory move | Protect source, destination, parent and affected ancestor predicates. Respect existing namespace jobs and cross-shard custody. |
| File or directory sync | Certify the required prior effects and prefix under the existing write-set rule. A later independent request cannot satisfy an earlier barrier. |
| Ownership or topology change | Fence the old generation and preserve takeover evidence. Queued ordinary work must yield to the transition. |

An unresolved prepare reserves its affected state. Unrelated reads and writes
can continue. A read that might return a version older than an acknowledged
write must resolve that write or wait on the affected state, including after
restart or takeover. Cover aliases, directory observations and sync callers
that depend on that state.

## First implementation

Start with two independent, unconditional inline overwrites of existing
replicated-eventual regular files on one write-set shard. Reuse the current
inline size bound and eligibility checks for primary content, stable
identity, placement and W of 1 or 2. Exclude ambiguous paths, overlapping
reservations, whole-journal sequence predicates, history work and source
adoption. Keep the ordinary path for other writes. Both paths must honor each
other's reservations.

### Separate operation lifetime from exclusive execution

The [scheduler](../../crates/sinomo-dfs/src/runtime_admission.rs) admits one
mutation per filesystem and shard. The [message worker](../../crates/sinomo-dfs/src/runtime_message.rs)
also holds the service lane and a mutable backend checkout during the peer
round. Raising the permit count alone would move the queue to those owners.
The physical journal writer already has separate prepare and commit sessions.

| Owner | Responsibility across a wait | Release before waiting |
|---|---|---|
| [Served request](../../crates/sinomo-dfs/src/served_request.rs) and [inline preparation](../../crates/sinomo-dfs/src/inline_preparation.rs) | Keep caller identity, original budget, verified binding and bounded claim. Join identical retries and reject changed bodies. | Shard permit, mutable service lane and backend checkout |
| [Metadata tables](../../crates/sinomo-dfs/src/metadata_tables.rs) | The durable prepare owns its intent and reservations. Existing recovery can rediscover it without a live caller. | Physical metadata writer |
| [Replica exchange](../../crates/sinomo-dfs/src/service_replica.rs) | Own immutable operation and prefix evidence, bounded transfer inputs, deadline and per-peer results for this operation. | Mutable coordinator and global topology read guard |
| [Publication guard](../../crates/sinomo-dfs/src/publication_guard.rs) | Reacquire current admission and validate evidence at each publication. Keep the component's data-root lease for its normal lifetime. | All publication capabilities before any further peer wait |

Split synchronous authorization into capture, exchange and completion.
**Release the lane even for the first eligible writer on an idle shard.**
The preparation shortcut for an empty queue cannot decide whether to hold
the lane during replication. B might arrive only after A has sent its probes.

Move owned inputs into the existing host continuation mechanism. Return the
resident backend and lane before running the exchange. Route replies to the
matching operation through the existing transport. Schedule a ready completion
without waiting for earlier requests to finish. A detached worker must retain
ownership of any work it can still perform, but no authority to publish under
a superseded generation.

### Move the overlap ahead of the peer round

The existing paired flush writes A's commit and B's prepare after A receives
its evidence. To overlap the two exchanges, allow B's prepare to become
durable while A is still waiting. For two ready writes, one valid history is

```text
Journal slot      s             s+1           s+2          s+3
Record            Prepare A     Prepare B     Commit B     Commit A
Visible heads     old A, old B  old A, old B  old A, B     A, B
```

1. **Plan and store.** Capture each write's own predicates under short
   admission. Release it for immutable content persistence. Remove the
   dependency on the previous writer's initial send. Revalidate the path,
   base, policy, placement, authority and durable binding on return. Reuse a
   valid plan. Only before durable preparation may ordinary admission replan
   or report a definite conflict.
2. **Prepare.** Under the shard writer, check the full conflict set and append
   each hidden prepare in sequence. Group frames that are ready together.
   Preserve exact frame bytes, reservations and separate prefix proofs. Send
   only after durable certification. Never delay a lone write to fill a batch.
   A later B can append to A's prefix without recalling A's exchange.
3. **Exchange.** When both prepares are ready, capture the same durable
   journal prefix through B for both probes. Keep each original prepare slot
   and digest. Start separate [fanouts](../../crates/sinomo-dfs/src/message_transport.rs).
   Match each reply to the authenticated peer, probe, operation, shard, epoch
   and prefix. Verify the object, version, hash and receipt generation for a
   content confirmation. Preserve one parallel exchange per eligible write,
   carrying its bytes with its metadata to members that also hold content.
   A holder outside the write set receives its own content request.
4. **Publish whichever is ready.** Reacquire the shard and writer. Verify
   the original prepared body, current primary, epoch, configuration and
   write-set generation. Require every current member and every submitted
   addition to acknowledge this operation. The write set must meet both the
   shard floor and this write's W. Independently require W confirmed holders.
   Recheck the exact prefix lineage, reserved rows, base and path predicates.
   An unrelated append alone cannot invalidate a valid independent operation.
   On stale evidence, release execution and obtain fresh proof for the same
   body. Never silently change its effects.
5. **Finish separately.** Apply each authorized transaction, receipt set,
   replay result, events and repair obligations exactly once. A commit may
   share a sync with other ready records. A missing proof for A cannot hold
   back B's flush. Return only B's result to B. Preserve the existing
   commit-plus-prepare optimization when that is the available pair.

### Handle moving prefixes and failures

The [probe format](../../crates/sinomo-dfs/src/protocol.rs) separates the
operation's original preparation from the prefix being acknowledged.
[Replica replay](../../crates/sinomo-dfs/src/metadata_backend/replay.rs)
rejects a target below the durable acknowledgement floor. A longer prefix
can arrive first, including through ordinary catch-up. Verify its exact
ancestry and re-probe the unresolved original operation against a current
extending prefix with fresh correlation. Never lower a floor or infer
authorization for A from B's reply. Give retries fair access to the next
prefix so continuous appends cannot starve an older operation.

Use the existing wire format first. A batch may contain both prepares while
carrying content for only the probed write. Validate the complete batch and
each holder binding on the receiver, including duplicate or empty suffixes.
Keep serial ingest for shapes without a proven persistence overlap. Measure
duplicate bytes and syncs before proposing a multi-operation RPC. Any new
semantics need explicit capability negotiation and safe mixed-version behavior.

| Interruption | Required outcome |
|---|---|
| Partial append, uncertain sync or segment rollover | Recover the exact complete prefix. Re-establish durability before using a surviving frame. Never acknowledge a torn or uncertified tail. |
| Caller leaves after preparation or B's message carries A's prepare first | Keep the original hidden change recoverable. No local abort or new ID. Return an unknown or possibly-applied outcome at the appropriate boundary. |
| B commits while A lacks W | Preserve B's result and A's reservations. Retry A independently when evidence is available. A metadata acknowledgement that reports missing content counts only for metadata. |
| Primary lost after B succeeds, before its commit reaches another member | A successor must resolve B from the replicated prepare and holder evidence before serving a stale view. A stalled A must not block B's recovery. Preserve the primary's confirmed durable receipt and verify the successor's own content locally. |
| Epoch changes or a late reply arrives | Fence old execution, reject mismatched evidence and let the serving authority reconcile the original operation. Never publish twice. |

Use the original caller budget and network reachability verdicts. A slow
reply does not establish loss. Keep pending operations recoverable through
[prepared-change recovery](../../crates/sinomo-dfs/src/service_prepare_recovery.rs).
Release active worker capacity when parking a request. Bound in-flight bytes
and calls per shard and per peer, reserve room for answers and completions,
and wake on progress rather than polling. A retry must not reset a live
caller's budget.

## Implementation order and exit criteria

1. **Expose the waits and model two operations.** Instrument queue turn,
   permit, backend checkout, pre-storage wait, content locks, peer exchange,
   re-entry and commit separately. Extend the
   [scheduler and commit models](../formal/cluster-verification.md)
   (`dfs-metadata-shard-concurrent-dispatch` and `dfs-single-round-write-commit`)
   with short admissions, distinct reservations and two pending writes. Preserve
   FIFO for conflicting work, atomic multi-shard exclusion and queued topology
   writer progress. Require witnesses for B finishing first and for A later
   recovering. Demonstrate that borrowing acknowledgements, accepting stale
   authority or a divergent prefix, and publishing too early each break an
   invariant. Exercise partial flushes and takeover with two unresolved bodies.
2. **Split the owner around one exchange.** Move peer waits out of mutable
   execution with a single outstanding write first. Demonstrate that an
   unrelated operation can acquire the lane and backend during a real held
   reply. Verify cancellation, re-entry, deadline and teardown before widening
   concurrency.
3. **Enable the two-write path.** Run the decisive test for both simultaneous
   and staggered arrival. Require two overlapping authority rounds on the same
   shard. Exercise both delivery orders, a replica already ahead, A below W
   with B at W, and a holder outside the write set. Crash before and after
   each prepare, commit and reply. Repeat after restart and takeover with
   A's recovery exchange blocked. Require independent visible results and
   the original receipts on retry. Test equal IDs with changed bytes, aliasing,
   rename, same-file conflict and sync as controls. Keep this path disabled
   if any safety or progress check fails.
4. **Remove content-root serialization.** The [inline store](../../crates/sinomo-dfs/src/content_store/inline_bindings/operations.rs)
   holds root mutation, reservation and resident-state locks across append
   and sync on primaries and holders. Move hashing and immutable checks
   outside exclusive storage work. Revalidate mutable state before appending.
   Group ready bindings through the existing [framed append primitive](../../crates/sinomo-storage/src/checksummed_frame.rs)
   with per-binding outcomes. Preserve cross-process exclusion, quota
   accounting, deduplication, reservation lifetime and garbage collection.
   A single append stream still serializes flushes. Partition it only with a
   recovery and migration design if same-root, different-shard measurements
   still show contention. Require independent streams to make progress while
   one is paused before claiming parallel persistence.
5. **Broaden conflict tracking and concurrency.** Move eligible planning to
   immutable snapshots and reuse the prepared row indexes for conflict checks.
   Extend to creates in different directories, then combine compatible parent
   changes for sibling creates with exact per-name outcomes. Widen the bounded
   window only after checking fairness and memory under pressure. Evaluate
   the browser's per-route limit last, separately from owner throughput.

Disable new admissions to the pipeline on fallback. Finish or recover existing
prepares under their original identities. The ordinary path must remain able
to replay every emitted history before enabling the optimization.

## Performance qualification

Use native barriers at actual receiver and publication boundaries, then the
six-node Docker harness with real process loss, storage and transport. Keep
debugging and tracing enabled. Run the unchanged
[serial write matrix](../../docker/measure-dfs-write-latency.py) for both
W=1/N=2 and W=2/N=3, both origins and all three shards. Require the existing
100 ms p95 gate and complete stage coverage for each distribution.

Compare baseline and candidate on fresh paired deployments, alternating
batches and reversing launch order in a second pair. Record actual write sets,
placements, history policy and initial shard size. Use distinct 4 KiB files
with 1, 2, 4 and 8 writers, splitting eight across two origins. Separate
creates from overwrites, same parent from different parents, one shard from
several sharing a content root, and durable volumes from memory-backed
storage. Verify committed bytes and effective policy from the opposite segment.

Report throughput, latency distributions, errors and timeouts alongside
concurrent worker and authority intervals, lock wait and hold times, queue
depth, in-flight bytes, replica traffic and sync counts. Join by exact RPC
identity and process incarnation. Keep per-node I/O, process windows and
coverage with the [standard performance tables](../../skills/sinomo-performance-analysis/SKILL.md).
Retain failures and raw evidence outside documentation.

Require repeatable gains in sustained same-shard throughput with lower waiting
time at matched concurrency before widening the pipeline. Report single-writer
and low-concurrency regressions separately. If throughput ranges overlap or
the effect changes sign across comparable pairs, leave the gain unresolved.
Fewer syncs or more concurrent RPCs alone do not establish a speedup.

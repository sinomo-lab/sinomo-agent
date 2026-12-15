/// Two short writer sessions per overwrite, with the peer round between.
/// A and B have distinct row reservations on one shard. A partial prepare
/// flush certifies only A. A successor obtains new evidence for both bodies.
module dfs_concurrent_writes {
  import dfs_metadata_shard_concurrent_dispatch.admitsSession from "./metadata_shard_concurrent_dispatch"
  import dfs_metadata_shard_concurrent_dispatch.RootFirst from "./metadata_shard_concurrent_dispatch"
  import dfs_metadata_shard_concurrent_dispatch.RootSecond from "./metadata_shard_concurrent_dispatch"
  import dfs_single_round_write_commit.memberRoundAtW from "./single_round_write_commit"

  type Fault = Correct | Borrow | Stale | Diverge | Early | OldRead
  type Window = {
    mode: Fault, durable: int, epoch: int, floor: int,
    ackEpoch: int -> int, ackCut: int -> int, content: Set[int],
    visible: Set[int], recorded: Set[int], first: int,
    // The old authority may have replied with no commit frame on the
    // successor. This fact is known to the checker, not to the reader.
    oldSuccess: Set[int], staleRead: bool,
    unsafeCommit: bool, partial: bool, alias: bool, queued: bool,
  }
  pure val writes = Set(1, 2)
  var window: Window

  action init = {
    nondet mode = oneOf(Set(Correct, Borrow, Stale, Diverge, Early, OldRead))
    nondet alias = oneOf(Set(false, true))
    window' = {
      mode: mode, durable: 0, epoch: 1, floor: 0,
      ackEpoch: writes.mapBy(_ => 0), ackCut: writes.mapBy(_ => 0),
      content: Set(), visible: Set(), recorded: Set(), first: 0,
      oldSuccess: Set(), staleRead: false, unsafeCommit: false, partial: false, alias: alias, queued: false,
    }
  }

  pure def row(x: Window, i: int): int = if (x.alias) 1 else i
  pure def admitted(x: Window, i: int): bool = {
    val reserved = writes.filter(j => j != i and
      (j <= x.durable or (j == 1 and i == 2)) and not(x.visible.contains(j)))
    admitsSession(if (i == 1) RootFirst else RootSecond,
      Set(row(x, i)), reserved.map(j => row(x, j)), x.queued)
  }

  action flush(n: int): bool = all {
    n > window.durable, admitted(window, n),
    window' = window.with("durable", n)
      .with("partial", window.partial or n == 1),
  }

  /// A reply may be held after the receiver raises its floor. An older
  /// probe that arrives later must re-probe through the extending cut.
  action persist(i: int): bool = all {
    i <= window.durable, not(window.content.contains(i)),
    window' = window.with("floor", window.durable)
      .with("content", window.content.union(Set(i))),
  }

  /// Certify this operation under the receiving member's current epoch.
  /// After takeover only a new probe can replace the preceding answer.
  action answer(i: int): bool = all {
    window.content.contains(i), not(window.visible.contains(i)),
    window.ackEpoch.get(i) != window.epoch,
    window' = window.with("ackEpoch", window.ackEpoch.set(i, window.epoch))
      .with("ackCut", window.ackCut.set(i, if (window.mode == Diverge) -1 else window.floor)),
  }

  pure def enough(x: Window, i: int): bool =
    memberRoundAtW(2, x.epoch == 2, i <= x.durable,
      x.ackEpoch.get(i) > 0, x.content.contains(i))

  action publish(i: int): bool = {
    val j = if (window.mode == Borrow) 3 - i else i
    val current = window.ackEpoch.get(j) == window.epoch
    val lineage = window.ackCut.get(j) >= j and window.ackCut.get(j) <= window.durable
    all {
      admitted(window, i), i <= window.durable, not(window.visible.contains(i)),
      enough(window, j), window.ackEpoch.get(j) > 0,
      current or window.mode == Stale,
      lineage or window.mode == Diverge,
      window' = window.with("visible", window.visible.union(Set(i)))
        .with("recorded", if (window.mode == Early) window.recorded else window.recorded.union(Set(i)))
        .with("first", if (window.first == 0) i else window.first)
        .with("unsafeCommit", window.unsafeCommit or not(current and lineage and i == j)),
    }
  }

  action queueFence = all {
    not(window.queued), window.epoch == 1, window.floor == 2,
    window' = window.with("queued", true),
  }

  /// Both prepares reached the member. Drop all later commit frames.
  /// For an alias the second prepare already depended on the first
  /// commit, so that earlier frame belongs to the retained prefix.
  action takeover = {
    val retained = if (window.alias) Set(1) else Set()
    all {
      window.queued, window.epoch == 1, window.floor == 2,
      window' = window.with("oldSuccess", window.visible)
        .with("visible", retained).with("recorded", retained)
        .with("epoch", 2).with("queued", false),
    }
  }

  pure def mayRead(x: Window, i: int): bool =
    x.epoch == 1 or x.visible.contains(i) or i > x.durable or x.mode == OldRead

  action read(i: int): bool = all {
    window.epoch == 2, mayRead(window, i),
    window' = window.with("staleRead", window.staleRead or
      (window.oldSuccess.contains(i) and not(window.visible.contains(i)))),
  }

  action step = any {
    flush(1), flush(2), persist(1), persist(2), answer(1), answer(2),
    publish(1), publish(2), queueFence, takeover, read(1), read(2),
    all { window.visible == writes or window.mode != Correct, window' = window },
  }
}

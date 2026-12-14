module dfs_concurrent_writes_safety {
  import dfs_concurrent_writes.* from "../../models/dfs/concurrent_writes"

  def sound = window.mode == Correct
  def justified = all {
    not(window.unsafeCommit),
    window.visible.subseteq(window.recorded),
    window.visible.subseteq(window.content),
    window.floor <= window.durable,
    window.alias and window.durable == 2 implies window.first == 1,
    window.queued implies not(admitted(window, 1) or admitted(window, 2)),
  }
  def safety = sound implies justified
  def witnessAlias = sound and window.alias and window.visible == writes
  def witnessBFirst = sound and window.visible == Set(2) and window.ackEpoch.get(1) == 0
  def witnessARecovers = sound and window.first == 2 and window.visible == writes and window.epoch == 2
  def witnessPartial = sound and window.partial and window.durable == 2 and window.visible == writes
  def witnessTakeoverBoth = sound and window.epoch == 2 and window.visible == Set() and window.content == writes
  def witnessBorrow = window.mode == Borrow and not(justified)
  def witnessStale = window.mode == Stale and not(justified)
  def witnessDiverge = window.mode == Diverge and not(justified)
  def witnessEarly = window.mode == Early and not(justified)
}

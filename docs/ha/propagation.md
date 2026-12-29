# Propagating Stuck Rule Transitions

A rule change takes two writes: the leader **proposes** the new rule, and once
enough poolers hold the proposal, it **decides** the rule. If the second write
never happens, the rule is **stuck**. This doc describes how a stuck rule is
finished. For the normal case, see [rule-change.md](rule-change.md).

Whoever finds a stuck rule can't just discard it. A quorum may already hold it,
and transactions may already have committed under it. So it is finished exactly as
it stands, with the same leader, cohort and policy, even if that leader is now
unreachable.

## Three words that are easy to confuse

- **Held by a quorum**: enough poolers have the WAL right now.
- **Durable**: no later leader can be chosen without it. See the
  [overview](consensus-overview.md).
- **Decided**: recorded as the current rule in `multigres.current_rule`.

A rule can be held by a quorum, and even durable, while it is still undecided.

## The leader is still running

The leader that proposed the rule finishes it. Its postgres monitor checks
whether enough standbys now hold the proposal, and if so decides it. The rule
belongs to the leader's own term, so once a quorum holds it, it is durable.

The leader doesn't do this after pledging a later term, or for a shard's first
rule.

## The leader is gone

The next leader finishes the rule as part of taking over:

1. **Recruit.** If the recruits can't rule out that the stuck rule was decided,
   enough of its cohort must be recruited too, not only the previous rule's.
2. **Choose a leader.** A pooler with the stuck rule outranks one without it. If
   no recruit has the stuck rule, it was never durable, and it is dropped.
3. **Finish the stuck rule.** The new leader is promoted, waits until a quorum of
   both the previous rule and the stuck rule holds it, and decides it.
4. **Write its own rule.** This is an ordinary rule change on top of the stuck
   rule. It may change only the leader, not the cohort or policy. Only when it is
   decided does the leader accept writes.

The stuck rule becomes durable in step 4, not in step 3. Until a quorum holds the
new leader's own rule, another failover can still choose a pooler that lacks the
stuck rule but has a rule with a higher number:

```text
Three nodes, any 2 make a quorum. A leads and proposes rule 6, but it reaches
only A, so it is stuck.

1. A is unreachable. B recruits B and C and writes rule 7, but it reaches only B.
2. Now B is unreachable. A recruits A and C to take over with rule 8. It copies
   rule 6 to C, so a quorum holds rule 6. Then A fails before it writes rule 8.

   A   [R6]
   B   [R7]
   C   [R6]

3. The next failover recruits B and C. Rule 7 is higher than rule 6, so B leads
   and rule 6 is dropped.
```

Clients lose nothing here: no transaction was ever committed under rule 6. But A
may already have recorded rule 6 as decided, because it does that in step 3. So
during a takeover, `current_rule` can say "decided" slightly too early.

## Externally certified changes

A certified change can also replace a stuck rule. It doesn't wait for the
previous cohort, because the certificate already vouches that the cohort can't
commit anything more. The stuck rule is then decided once a quorum of the _new_
cohort holds it.

## Implementation map

| Concern                               | Code                                                                                                                             |
| ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| The leader finishing its own rule     | `remedialActionDecideStuckProposal` in [postgres_monitor.go](../../go/services/multipooler/internal/manager/postgres_monitor.go) |
| Finishing it during a takeover        | `UpdateRule` in [rule_store.go](../../go/services/multipooler/internal/manager/consensus/rule_store.go)                          |
| How many poolers must be recruited    | `proveRevokedByRecruitment` in [outgoing_rule.go](../../go/common/consensus/outgoing_rule.go)                                    |
| Which standbys must hold a stuck rule | `RuleTransition.WritePolicy` in [rule_transition.go](../../go/common/consensus/rule_transition.go)                               |

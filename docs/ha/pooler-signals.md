# Pooler signals

How a pooler tells multiorch what it knows and what it wants, and where
multiorch decides what that means. Read this before adding a field that HA
decisions depend on.

## Three layers

| Layer          | Where                                              | What it holds                                                                                            |
| -------------- | -------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| Facts          | `AvailabilityStatus.facts` (`AvailabilityFacts`)   | What the pooler observes about itself, such as its postgres status. Raw observations, never conclusions. |
| Intent         | `AvailabilityStatus.intent` (`AvailabilityIntent`) | What the pooler wants, such as a preference not to lead. Each field documents its strength.              |
| Interpretation | `go/common/ha` (`pooler_signals.go`)               | Pure functions that turn facts, intent and `ConsensusStatus` into answers like `LeaderWriteBlocker`.     |

Poolers report facts and intent. They never report verdicts like "replace me":
multiorch decides what the signals imply. That keeps the policy in one place,
so improving it takes a multiorch upgrade, not a pooler rollout. The
interpretation functions are pure, so a pooler could also run them itself later.

Analyzers and other decision code ask the interpretation layer questions. They
don't read raw signals. The interpretation functions take an `ha.PoolerReport`
(the pooler's `ConsensusStatus`, `AvailabilityStatus` and leadership mode), so
they can't depend on `Status`. Like the rest of `go/common/ha`, they must be
deterministic: no clock reads, goroutines or map-order dependence.

## AvailabilityStatus vs Status

`multipoolermanagerdata.Status` serves many readers (multigateway,
observability, debugging) and may grow freely. `AvailabilityStatus` is the
curated set of pooler signals for HA decisions. Decision logic should need only:

- `ConsensusStatus`: the pooler's rules and position.
- `AvailabilityStatus`: the pooler's facts and intent.
- Topology: how the pooler is configured, such as its leadership mode.
- Multiorch's own observations, such as how recently it heard from the pooler.

Some facts belong in both, such as postgres status. That duplication is
deliberate:

- Fill both copies from one value when building the report, so they can't
  disagree. Test that they match.
- Keep a field's name and type in a copy only if the meaning is identical. If
  decision logic needs a different meaning, give it a different name.

## Which rule counts

A pooler knows a rule at one of three tiers:

| Tier     | Where                                                     | Meaning                                                                      |
| -------- | --------------------------------------------------------- | ---------------------------------------------------------------------------- |
| Decided  | its WAL, as the decision                                  | The pooler recorded the rule as decided.                                     |
| Proposed | its WAL, as a proposal                                    | The leader wrote it; it may still be discarded.                              |
| Intended | recorded by RPC (`replication_primary`), ahead of its WAL | What the pooler was told. Promote records it before pg_promote, for example. |

Decided and proposed rules are evidence. "Decided" is this pooler's own record:
a proposal can reach quorum before any pooler records it as decided. An intended rule isn't evidence
that anything happened. HA judgments, such as whether a leader was demoted, and
write safety use evidence only. Convergence, such as choosing whom to follow,
may act on intent. Name helpers for the tiers they read: `HighestIntendedRule`
and `SelfConsensusRole` include the intended rule.

## Read order

Some conclusions depend on the order in which the pooler reads its state when
it builds a report. `Status()` reads:

1. The rule recorded by RPC (`ConsensusStatus.replication_primary`) and
   `facts.promote_running`, together.
2. The rule in the pooler's WAL (`ConsensusStatus.current_position`).
3. Postgres status.

That order supports two conclusions:

- **Demoted:** the WAL rule names the pooler leader, but postgres is a standby.
  Only a primary can write that rule, so postgres was demoted after promoting.
- **Abandoned promotion:** a rule making the pooler leader is recorded but
  not in its WAL, or proposed but not decided in its WAL, and no Promote is
  running. A successful Promote writes its rule to the WAL before it ends, so
  this one never finished. One exception: if the rule is proposed in the WAL
  and postgres is a primary, the rule is waiting on followers, and the
  quorum-progress checks judge that. A leader's own rule changes, such as
  adding a cohort member, keep its term and never count.

A change to the order, or a new conclusion that depends on it, needs the same
kind of argument.

## Adding a signal

1. **Check a decision reads it.** If only dashboards or logs need it, it goes in
   `Status`.
2. **Pick facts or intent.** An observation goes in `facts`. Something the
   pooler wants goes in `intent`. If it reads like a conclusion ("I should be
   replaced"), report the observation behind it instead.
3. **Document intent strength.** Say whether it only orders candidates,
   excludes the pooler, or asks multiorch to act.
4. **Document the zero value.** Older poolers leave the field unset, and it must
   mean "unknown" or "no preference", never something that triggers action.
5. **Interpret it in one place.** Add or update a function in the
   interpretation layer and call it from the analyzer.

## Rolling out a change

Poolers and multiorch upgrade independently, so each change must be safe with
either side older.

- **New signal:** multiorch treats the unset value as "no signal". Behavior
  improves once poolers report it.
- **Moving a signal:** the pooler publishes it in both places. Where multiorch
  stores incoming reports (`store/pooler.go`), it fills the new field from the
  old one for older poolers, so the interpretation layer reads only the new
  field. Drop the old one only once no supported pooler or multiorch version
  reads it.
- **Retiring a signal:** stop reading it in multiorch first. Poolers stop
  publishing it in a later release.

`promote_running` is `optional`, so multiorch can tell "not running" from "not
reported". Older poolers don't report it, and report PROMOTING only during
pg_promote, so multiorch judges their promotions as it did before the fact
existed. A fact whose zero value would mean something must be `optional` for
the same reason.

## Migration targets

Fields and code that predate this layout, with their end states:

- `AvailabilityStatus.cohort_eligibility_status` is intent: it moves into
  `intent`.
- `AvailabilityStatus.suspected_divergence` is a fact: it moves into `facts`.
- Decision code reads no `Status` field. Failover-slot readiness and postgres
  readiness become facts, moved as that code is touched.
- `AvailabilityStatus.leadership_status` (REQUESTING_DEMOTION) and the PROMOTING
  postgres status are read only from older poolers. Delete them, and the
  pooler's `promotionInProgress`, once no supported version needs them.
- `ReplicationPrimary` is renamed `IntendedPrimary`, so the proto names its
  tier.

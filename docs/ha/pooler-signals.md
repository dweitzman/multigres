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
(the pooler's `ConsensusStatus` and `AvailabilityStatus`), so they can't depend
on `Status`. Like the rest of `go/common/ha`, they must be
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

A pooler's rule can be read two ways (`go/common/consensus`):

| Read     | Selector             | Meaning                                                                                                                         |
| -------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| WAL      | `WALTransition`      | The rule in its own WAL: a decision, and maybe a proposal the leader wrote. Evidence.                                           |
| Intended | `IntendedTransition` | The higher of its WAL rule and a rule it was told by RPC (`replication_primary`), which no WAL need hold yet. What it believes. |

When the intended rule is ahead of the WAL rule, the pooler was told of a rule it
hasn't written or received; Promote records its rule that way before pg_promote.
"Decided" is this pooler's own record: a proposal can reach quorum before any
pooler records it as decided.

Judgments about who leads, and write safety, use the WAL rule only. The intended
rule shows what the pooler was told, for example that a promotion is under way.
Convergence, such as choosing whom to follow, may act on the intended rule.
Helper names say which they read: `HighestIntendedRule` and `SelfIntendedRole`
read the intended rule; `HighestDecidedRule` and `IsActiveLeader` don't.

## Read order

Some conclusions depend on the order in which a pooler reads its state for a
report: `haReport` in the multipooler manager shows the order and what it
guarantees. A change to the order, or a new conclusion that depends on it,
needs the same kind of argument.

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
  takes in reports from poolers, it fills the new field from the old one for older
  poolers, so the interpretation layer reads only the new
  field. Drop the old one only once no supported pooler or multiorch version
  reads it.
- **Retiring a signal:** stop reading it in every reader first (multiorch and
  the multigres-operator). Poolers stop publishing it in a later release.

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
  postgres status are read only from older poolers. Code that exists only for
  older versions lives in a `legacy.go` in each package (or says so where it
  can't), to be deleted once no supported version needs it.
- `ReplicationPrimary` holds only the rule told by RPC, so it should be renamed
  to say so ("the primary this pooler was told to follow"), not "intended",
  which means the higher of the WAL and told rules.

# Pooler signals

How a pooler tells multiorch what it knows and what it wants, and where
multiorch decides what that means. Read this before adding a field that HA
decisions depend on.

## Facts and intent

A pooler reports its signals in `AvailabilityStatus`
([pooler_signals.proto](../../proto/pooler_signals.proto)):

| Part   | Where                                              | What it holds                                                                                 |
| ------ | -------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| Facts  | `AvailabilityStatus.facts` (`AvailabilityFacts`)   | What the pooler observes about itself, such as its postgres recovery mode. Never conclusions. |
| Intent | `AvailabilityStatus.intent` (`AvailabilityIntent`) | What the pooler wants, such as a preference not to lead. Each field documents its strength.   |

Poolers report facts and intent. They never report verdicts like "replace me":
multiorch decides what the signals imply. That keeps the policy in one place,
so improving it takes a multiorch upgrade, not a pooler rollout.

The interpretation lives in `go/common/ha` (`pooler_signals.go`): pure
functions that take an `ha.PoolerReport` (a pooler's `ConsensusStatus` and
`AvailabilityStatus`) and answer questions like `LeaderLeaving` or
`PrefersNotToLead`. Decision code asks these questions instead of reading raw
signals, and since they take only the report, they can't depend on `Status`.
Like the rest of `go/common/ha`, they must be deterministic: no clock reads,
goroutines or map-order dependence.

## AvailabilityStatus vs Status

`multipoolermanagerdata.Status` serves many readers (multigateway,
observability, debugging) and may grow freely. `AvailabilityStatus` is the
curated set of pooler signals for HA decisions. Decision logic should need only:

- `ConsensusStatus`: the pooler's rules and position.
- `AvailabilityStatus`: the pooler's facts and intent.
- Topology: how the pooler is configured, such as its leadership mode.
- Multiorch's own observations, such as how recently it heard from the pooler.

Some observations appear in both. Keep a field's name in both only if its
meaning is identical; otherwise give it a different name. For example,
`Status.postgres_status` mixes the process lifecycle (STARTING), an action in
progress (PROMOTING) and the recovery mode, while the fact
`AvailabilityFacts.recovery_mode` is only the recovery mode, and
`promote_running` reports promotions. Fill both from the same read when
building the report, so they can't disagree.

## Read order

Some conclusions depend on the order in which a pooler reads its state for a
report: `haReport` in the multipooler manager shows the order and what it
guarantees. For example, it reads the rule recorded by RPC together with
`promote_running` before the rule in the WAL, so a promotion that finishes
mid-report never looks abandoned. A change to the order, or a new conclusion
that depends on it, needs the same kind of argument and a test like
`TestHAReport_PromoteFinishingMidReportIsNotAbandoned`.

## Adding a signal

1. **Check a decision reads it.** If only dashboards or logs need it, it goes in
   `Status`.
2. **Pick facts or intent.** An observation goes in `facts`. Something the
   pooler wants goes in `intent`. If it reads like a conclusion ("I should be
   replaced"), report the observation behind it instead.
3. **Document intent strength.** Say whether it only orders candidates,
   excludes the pooler, or asks multiorch to act.
4. **Document the zero value.** Older poolers leave the field unset, and it must
   mean "unknown" or "no preference", never something that triggers action. If
   the zero value would mean something, make the field `optional`, as
   `promote_running` is, so a reader can tell "false" from "not reported".
5. **Interpret it in one place:** add or update a function in `go/common/ha`
   and call it from decision code.

## Rolling out a change

Poolers and multiorch upgrade independently, so each change must be safe with
either side older.

- **New signal:** multiorch treats the unset value as "no signal". Behavior
  improves once poolers report it.
- **Moving a signal:** the pooler publishes it in both places. Where multiorch
  takes in reports, it fills the new field from the old one for older poolers,
  so its decisions read only the new field. Drop the old one only once no
  supported pooler or multiorch version reads it.
- **Retiring a signal:** stop reading it in every reader first (multiorch and
  the multigres-operator). Poolers stop publishing it in a later release.

## Migration targets

Fields that predate this layout, with their end states:

- `AvailabilityStatus.cohort_eligibility_status` is intent: it moves into
  `intent`.
- `AvailabilityStatus.suspected_divergence` is a fact: it moves into `facts`.
- Decision code reads no `Status` field. Failover-slot readiness and postgres
  readiness become facts, moved as that code is touched.
- `AvailabilityStatus.leadership_status` (REQUESTING_DEMOTION) and the PROMOTING
  postgres status are to be read only from older poolers. Code that exists only
  for older versions lives in a `legacy.go` in each package (or says so where it
  can't), to be deleted once no supported version needs it.

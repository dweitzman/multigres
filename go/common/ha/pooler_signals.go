// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ha

import (
	"fmt"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// This file is the interpretation layer for pooler signals: the one place that
// turns what a pooler reports into plain answers for HA decisions. Callers ask
// these questions rather than reading raw signals; see
// docs/ha/pooler-signals.md.

// PoolerReport is what HA decisions know about one pooler: its own report.
type PoolerReport struct {
	Consensus    *clustermetadatapb.ConsensusStatus
	Availability *clustermetadatapb.AvailabilityStatus
}

// LeaderLeaving reports whether a leader says it is leaving: it is unwilling to
// serve in the cohort, or it requested demotion for its current term. The
// leader states this itself, so it is acted on without waiting for a fresher
// report.
func LeaderLeaving(r PoolerReport) bool {
	return CohortIneligible(r) || legacyRequestedDemotionThisTerm(r)
}

// CohortIneligible reports whether a pooler has said it is unwilling to serve
// as a cohort member. UNKNOWN (including from poolers that don't publish the
// field) and ELIGIBLE both return false. Eligibility is a current intent and
// not term-gated; staleness comes from the freshness of the surrounding report.
func CohortIneligible(r PoolerReport) bool {
	signal := r.Availability.GetCohortEligibilityStatus().GetSignal()
	return signal == clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE
}

// PrefersNotToLead reports whether a pooler would rather another candidate
// lead: it declares PREFER_NOT. A pooler that declares no intent at all
// predates the preference, and resigns only by publishing REQUESTING_DEMOTION,
// so that counts for it instead. It only orders otherwise-equal candidates;
// see LeadershipPreference.
//
// A pooler that declares intent is judged by its preference alone, so a
// REQUESTING_DEMOTION it publishes for other reasons (its postgres in
// recovery, a failed Promote, or a resignation left from an earlier term)
// doesn't rank it last.
func PrefersNotToLead(r PoolerReport) bool {
	if intent := r.Availability.GetIntent(); intent != nil {
		return intent.GetLeadershipPreference() == clustermetadatapb.LeadershipPreference_LEADERSHIP_PREFERENCE_PREFER_NOT
	}
	return legacyRequestedDemotion(r)
}

// WriteBlocker is what, by a leader's own report, keeps it from accepting
// writes. Each is a cause for multiorch to weigh, not proof the leader is gone.
type WriteBlocker int

const (
	// WriteBlockerNone: the report shows nothing in the way. Whether postgres
	// is up and ready is judged separately.
	WriteBlockerNone WriteBlocker = iota
	// WriteBlockerPromoting: Promote is running and hasn't finished.
	WriteBlockerPromoting
	// WriteBlockerPromotionAbandoned: the pooler was told to lead and reports
	// no Promote running, so the promotion will never finish. Not when postgres
	// is a primary and the rule is proposed in its WAL: that waits on followers.
	WriteBlockerPromotionAbandoned
	// WriteBlockerPostgresStandby: postgres is in recovery and no promotion is
	// under way, e.g. it was demoted after promoting, never received Promote, or
	// a recruit revoked its leadership.
	WriteBlockerPostgresStandby
)

// String describes the blocker in a few words, for logs and problem reports.
func (b WriteBlocker) String() string {
	switch b {
	case WriteBlockerNone:
		return "nothing blocks writes"
	case WriteBlockerPromoting:
		return "promotion still running"
	case WriteBlockerPromotionAbandoned:
		return "promotion stopped before finishing"
	case WriteBlockerPostgresStandby:
		return "postgres is a standby"
	default:
		return fmt.Sprintf("WriteBlocker(%d)", int(b))
	}
}

// LeaderWriteBlocker reports what keeps a pooler that multiorch considers
// leader from accepting writes. It reads only the pooler's own report.
func LeaderWriteBlocker(r PoolerReport) WriteBlocker {
	if told, proposed := becomingLeader(r); told || proposed {
		running, reported := promoteRunning(r.Availability)
		switch {
		case running:
			return WriteBlockerPromoting
		// A primary whose new rule is proposed in its WAL is waiting on
		// followers; the quorum-progress checks judge that, not this one.
		case reported && (!proposed || !postgresIsPrimary(r.Availability)):
			return WriteBlockerPromotionAbandoned
		}
		// Older poolers don't say whether Promote runs: judge them as before.
	}
	if postgresInRecovery(r.Availability) {
		return WriteBlockerPostgresStandby
	}
	return WriteBlockerNone
}

// LeaderCanWrite reports whether nothing in a leader's report keeps it from
// writing and its postgres is a primary. Whether it is leaving is a separate
// question: a leaving leader can still write until it steps down.
func LeaderCanWrite(r PoolerReport) bool {
	return LeaderWriteBlocker(r) == WriteBlockerNone && postgresIsPrimary(r.Availability)
}

// becomingLeader reports whether the pooler has a rule that starts its
// leadership and isn't decided in its WAL: told by RPC but not in its WAL
// (its intended rule is ahead of its WAL rule), or proposed in its WAL. A rule
// it was told is missing from the WAL only while Promote writes it (an
// unacknowledged write is invisible to other sessions) or if it was never
// written.
func becomingLeader(r PoolerReport) (told, proposed bool) {
	self := r.Consensus.GetId()
	wal := commonconsensus.WALTransition(r.Consensus)
	intended := commonconsensus.IntendedTransition(r.Consensus)
	told = intended.CompareAuthority(wal) > 0 &&
		startsLeadership(intended.PossiblyUndecidedRule(), wal.PossiblyUndecidedRule(), self)
	proposed = !wal.IsDecided() && startsLeadership(wal.Proposal(), wal.Decision(), self)
	return told, proposed
}

// startsLeadership reports whether rule makes self leader where from didn't,
// or at a higher coordinator term. Rule changes a leader makes itself (cohort
// changes, advances) keep its term, so they don't count.
func startsLeadership(rule, from *clustermetadatapb.ShardRule, self *clustermetadatapb.ID) bool {
	if !commonconsensus.RuleNamesLeader(rule, self) {
		return false
	}
	return !commonconsensus.RuleNamesLeader(from, self) ||
		rule.GetRuleNumber().GetCoordinatorTerm() > from.GetRuleNumber().GetCoordinatorTerm()
}

// promoteRunning reports whether a Promote is running on the pooler, and
// whether the pooler said either way.
func promoteRunning(av *clustermetadatapb.AvailabilityStatus) (running, reported bool) {
	facts := av.GetFacts()
	return facts.GetPromoteRunning(), facts != nil && facts.PromoteRunning != nil
}

func postgresIsPrimary(av *clustermetadatapb.AvailabilityStatus) bool {
	return av.GetFacts().GetRecoveryMode() == clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY
}

func postgresInRecovery(av *clustermetadatapb.AvailabilityStatus) bool {
	return av.GetFacts().GetRecoveryMode() == clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY
}

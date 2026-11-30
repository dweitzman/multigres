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

// PoolerReport is what HA decisions know about one pooler: its own report plus
// how topology configures it.
type PoolerReport struct {
	Consensus      *clustermetadatapb.ConsensusStatus
	Availability   *clustermetadatapb.AvailabilityStatus
	LeadershipMode clustermetadatapb.LeadershipMode
}

// LeaderNeedsReplacement reports whether a leader's own report says it is
// leaving: it is unwilling to serve in the cohort (CohortIneligible), or, from
// older poolers, it requested demotion at its current term. The leader states
// this itself, so a fresher report can't refute it.
func LeaderNeedsReplacement(r PoolerReport) bool {
	// A static leader leads without consensus, so there is no one to replace it.
	if r.LeadershipMode == clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_STATIC {
		return false
	}
	return CohortIneligible(r.Availability) || legacyRequestedDemotion(r)
}

// legacyRequestedDemotion reports REQUESTING_DEMOTION at the pooler's current
// term, which older poolers publish when they resign.
func legacyRequestedDemotion(r PoolerReport) bool {
	ls := r.Availability.GetLeadershipStatus()
	if ls.GetSignal() != clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION {
		return false
	}
	position := r.Consensus.GetCurrentPosition().GetPosition()
	term := commonconsensus.PossiblyUndecidedRule(position).GetRuleNumber().GetCoordinatorTerm()
	return ls.GetLeaderTerm() != 0 && ls.GetLeaderTerm() == term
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
	// WriteBlockerPromotionAbandoned: the pooler was told to lead but no
	// Promote is running, so the promotion will never finish.
	WriteBlockerPromotionAbandoned
	// WriteBlockerDemoted: the pooler promoted, then its postgres became a
	// standby.
	WriteBlockerDemoted
	// WriteBlockerInRecovery: postgres is a standby and the pooler doesn't
	// know it leads, e.g. it never received Promote or a recruit revoked it.
	WriteBlockerInRecovery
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
	case WriteBlockerDemoted:
		return "promoted, then postgres became a standby"
	case WriteBlockerInRecovery:
		return "postgres in recovery without being told to lead"
	default:
		return fmt.Sprintf("WriteBlocker(%d)", int(b))
	}
}

// LeaderWriteBlocker reports what keeps a pooler that multiorch considers
// leader from accepting writes. It reads only the pooler's own report.
func LeaderWriteBlocker(r PoolerReport) WriteBlocker {
	if postgresDemoted(r) {
		return WriteBlockerDemoted
	}
	if becomingLeader(r) {
		if PromoteRunning(r.Availability) {
			return WriteBlockerPromoting
		}
		return WriteBlockerPromotionAbandoned
	}
	if PostgresIsStandby(r.Availability) {
		return WriteBlockerInRecovery
	}
	return WriteBlockerNone
}

// postgresDemoted reports whether the rule in a pooler's own WAL names it
// leader while its postgres is a standby. Only a primary can write that rule,
// and the pooler reads it before its postgres status, so postgres was demoted
// after promoting. Two cases don't count:
//   - a rule recorded only by RPC (ReplicationPrimary): Promote records it
//     before pg_promote runs;
//   - a rule revoked by a recruit the pooler accepted: recruiting a leader
//     makes it a standby, and a coordinator is replacing it.
func postgresDemoted(r PoolerReport) bool {
	walPosition := r.Consensus.GetCurrentPosition().GetPosition()
	return PostgresIsStandby(r.Availability) &&
		commonconsensus.RuleNamesLeader(commonconsensus.PossiblyUndecidedRule(walPosition), r.Consensus.GetId()) &&
		!commonconsensus.IsRuleRevoked(walPosition, r.Consensus.GetTermRevocation())
}

// becomingLeader reports whether a rule naming the pooler is recorded by RPC
// ahead of its WAL, or proposed in its WAL but not yet decided.
func becomingLeader(r PoolerReport) bool {
	self := r.Consensus.GetId()
	walPosition := r.Consensus.GetCurrentPosition().GetPosition()
	rpcPosition := commonconsensus.ReplicationPrimaryOrNil(r.Consensus).GetPosition()
	recordedAhead := commonconsensus.RuleNamesLeader(commonconsensus.PossiblyUndecidedRule(rpcPosition), self) &&
		commonconsensus.CompareRulePosition(rpcPosition, walPosition) > 0
	proposedInWAL := !commonconsensus.IsRuleDecided(walPosition) &&
		commonconsensus.RuleNamesLeader(walPosition.GetProposal(), self)
	return recordedAhead || proposedInWAL
}

// PromoteRunning reports whether a Promote is running on the pooler. Older
// poolers don't report it, but do report PROMOTING during pg_promote.
func PromoteRunning(av *clustermetadatapb.AvailabilityStatus) bool {
	return av.GetFacts().GetPromoteRunning() || PostgresIsPromoting(av)
}

// PostgresIsStandby reports whether the pooler's postgres is running as a
// standby (in recovery and accepting connections).
func PostgresIsStandby(av *clustermetadatapb.AvailabilityStatus) bool {
	return av.GetFacts().GetPostgresStatus() == clustermetadatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
}

// PostgresIsPromoting reports whether the pooler is promoting its postgres.
func PostgresIsPromoting(av *clustermetadatapb.AvailabilityStatus) bool {
	return av.GetFacts().GetPostgresStatus() == clustermetadatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING
}

// CohortIneligible reports whether a pooler has said it is unwilling to serve
// as a cohort member. UNKNOWN (including from poolers that don't publish the
// field) and ELIGIBLE both return false. Eligibility is a current intent and
// not term-gated; staleness comes from the freshness of the surrounding report.
func CohortIneligible(av *clustermetadatapb.AvailabilityStatus) bool {
	signal := av.GetCohortEligibilityStatus().GetSignal()
	return signal == clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE
}

// PrefersNotToLead reports whether a pooler would rather another candidate lead.
// It only orders otherwise-equal candidates; see LeadershipPreference.
func PrefersNotToLead(av *clustermetadatapb.AvailabilityStatus) bool {
	return av.GetIntent().GetLeadershipPreference() == clustermetadatapb.LeadershipPreference_LEADERSHIP_PREFERENCE_PREFER_NOT
}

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
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// This file is the interpretation layer for pooler signals: the one place that
// turns what a pooler reports into plain answers for HA decisions. Callers ask
// these questions rather than reading raw signals; see
// docs/ha/pooler-signals.md.
//
// TODO: interpret postgres's state here too, from AvailabilityStatus.facts,
// once the analyzer's promotion handling moves to promote_running; decision
// code still reads Status.postgres_status for it.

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
// lead: it declares PREFER_NOT, or it published REQUESTING_DEMOTION when it
// resigned (poolers that predate the preference). It only orders
// otherwise-equal candidates; see LeadershipPreference.
func PrefersNotToLead(r PoolerReport) bool {
	return r.Availability.GetIntent().GetLeadershipPreference() == clustermetadatapb.LeadershipPreference_LEADERSHIP_PREFERENCE_PREFER_NOT ||
		legacyRequestedDemotion(r)
}

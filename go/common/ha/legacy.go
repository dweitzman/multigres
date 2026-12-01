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
	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// This file reads REQUESTING_DEMOTION, which poolers publish when they resign.
// Delete it once no supported pooler publishes it, and every reader (multiorch
// and the multigres-operator) has moved to the leadership preference.

// legacyRequestedDemotion reports whether a pooler published
// REQUESTING_DEMOTION, for any term. PrefersNotToLead reads it only for poolers
// that predate the leadership preference.
func legacyRequestedDemotion(r PoolerReport) bool {
	return r.Availability.GetLeadershipStatus().GetSignal() == clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION
}

// legacyRequestedDemotionThisTerm reports whether a pooler published
// REQUESTING_DEMOTION for its current term, so a leftover signal from an
// earlier term is ignored. The term comes from the possibly-undecided rule in
// its WAL, so a resignation during a promotion that never decided still counts.
func legacyRequestedDemotionThisTerm(r PoolerReport) bool {
	if !legacyRequestedDemotion(r) {
		return false
	}
	term := commonconsensus.PossiblyUndecidedRule(r.Consensus.GetCurrentPosition().GetPosition()).GetRuleNumber().GetCoordinatorTerm()
	leaderTerm := r.Availability.GetLeadershipStatus().GetLeaderTerm()
	return leaderTerm != 0 && leaderTerm == term
}

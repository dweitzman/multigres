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

package analysis

import (
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
)

// These set the parts of a leader's report whose fields differ between
// versions, so the decision table's cases mean the same thing on each.

// setCasePostgres reports postgres as a current pooler does: in Status and in
// the facts, with readiness to match.
func setCasePostgres(h *multiorchdatapb.PoolerHealthState, postgres string) {
	status := map[string]clustermetadatapb.PostgresStatus{
		"primary": clustermetadatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY,
		"standby": clustermetadatapb.PostgresStatus_POSTGRES_STATUS_STANDBY,
		"unknown": clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN,
	}[postgres]
	h.Status.PostgresStatus = status
	h.Status.PostgresRunning = postgres != "unknown"
	h.Status.PostgresReady = postgres != "unknown"
	availability(h).Facts.PostgresStatus = status
}

// setCasePromote reports whether a Promote is running. "unreported" is an
// older pooler, which leaves the field unset; "legacy-promoting" is an older
// pooler reporting PROMOTING during pg_promote, as multiorch's legacy fill
// presents it: promote_running set, postgres status unknown.
func setCasePromote(h *multiorchdatapb.PoolerHealthState, promote string) {
	switch promote {
	case "running":
		availability(h).Facts.PromoteRunning = new(true)
	case "idle":
		availability(h).Facts.PromoteRunning = new(false)
	case "legacy-promoting":
		h.Status.PostgresStatus = clustermetadatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING
		h.Status.PostgresReady = false
		availability(h).Facts.PostgresStatus = clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN
		availability(h).Facts.PromoteRunning = new(true)
	}
}

// setCaseLeaving reports the leader unwilling to stay in the cohort.
func setCaseLeaving(h *multiorchdatapb.PoolerHealthState) {
	availability(h).CohortEligibilityStatus = &clustermetadatapb.CohortEligibilityStatus{
		Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
	}
}

func availability(h *multiorchdatapb.PoolerHealthState) *clustermetadatapb.AvailabilityStatus {
	if h.AvailabilityStatus == nil {
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{}
	}
	if h.AvailabilityStatus.Facts == nil {
		h.AvailabilityStatus.Facts = &clustermetadatapb.AvailabilityFacts{}
	}
	return h.AvailabilityStatus
}

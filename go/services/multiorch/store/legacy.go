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

package store

import (
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
)

// This file adapts reports from older poolers. Delete it once no supported
// pooler predates AvailabilityStatus.facts.

// fillLegacyFacts fills the facts that poolers predating parts of
// AvailabilityFacts report only in Status, so HA decisions read one place:
//   - no postgres_status fact: Status's is copied;
//   - PROMOTING, in either place (the fact no longer carries it): reported as
//     promote_running instead, with postgres status unknown.
func fillLegacyFacts(h *multiorchdatapb.PoolerHealthState) {
	st := h.GetAvailabilityStatus().GetFacts().GetPostgresStatus()
	if st == clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN {
		st = h.GetStatus().GetPostgresStatus()
	}
	if st == clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN {
		return
	}
	if h.AvailabilityStatus == nil {
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{}
	}
	if h.AvailabilityStatus.Facts == nil {
		h.AvailabilityStatus.Facts = &clustermetadatapb.AvailabilityFacts{}
	}
	facts := h.AvailabilityStatus.Facts
	if st == clustermetadatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING {
		facts.PostgresStatus = clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN
		if facts.PromoteRunning == nil {
			facts.PromoteRunning = new(true)
		}
		return
	}
	facts.PostgresStatus = st
}

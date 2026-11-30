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

// fillLegacyFacts copies postgres status from Status into AvailabilityStatus
// facts for older poolers that only report it in Status, so HA decisions read
// one place. Remove once every supported pooler reports the fact.
func fillLegacyFacts(h *multiorchdatapb.PoolerHealthState) {
	st := h.GetStatus().GetPostgresStatus()
	if st == clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN ||
		h.GetAvailabilityStatus().GetFacts().GetPostgresStatus() != clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN {
		return
	}
	if h.AvailabilityStatus == nil {
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{}
	}
	if h.AvailabilityStatus.Facts == nil {
		h.AvailabilityStatus.Facts = &clustermetadatapb.AvailabilityFacts{}
	}
	h.AvailabilityStatus.Facts.PostgresStatus = st
}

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

package consensus

import (
	"time"

	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

// Recruitable reports whether p would accept a recruit, judged by its last
// report, which must be within freshness of now. Recruit refuses the same cases,
// so this doesn't guard correctness. It keeps multiorch from recruiting, and so
// demoting, a leader for a failover that can't finish.
func Recruitable(p *multiorchdatapb.PoolerHealthState, now time.Time, freshness time.Duration) bool {
	h, fresh := snapshot.HealthWithin(p, now, freshness)
	if !fresh || !h.GetStatus().GetIsInitialized() {
		return false
	}
	// Draining (graceful shutdown or an admin-stopped WAL receiver).
	if types.PoolerIsCohortIneligible(h.GetAvailabilityStatus()) {
		return false
	}
	// Recruit reads the position from postgres. The reported one may be cached,
	// so it doesn't show that postgres can answer.
	if !h.GetStatus().GetPostgresReady() || h.GetConsensusStatus().GetCurrentPosition() == nil {
		return false
	}
	// Hasn't caught back up from a pg_rewind yet.
	return h.GetConsensusStatus().GetRecruitBlockedUntil() == nil
}

// recruitableOf returns the poolers that are recruitable now.
func recruitableOf(poolers []*multiorchdatapb.PoolerHealthState) []*multiorchdatapb.PoolerHealthState {
	now := time.Now()
	var out []*multiorchdatapb.PoolerHealthState
	for _, p := range poolers {
		if Recruitable(p, now, snapshot.DefaultObservationFreshness) {
			out = append(out, p)
		}
	}
	return out
}

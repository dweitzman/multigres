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
	"maps"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
)

// recruitHealth is the per-pooler health a failover judges its candidates by. It
// starts as the cohort snapshot taken when the failover began and takes each
// pooler's availability status from its Recruit response as that arrives.
//
// The snapshot can predate a resignation: a leader that is mid-ResignLeadership
// is seen as "in recovery" before it publishes REQUESTING_DEMOTION. A Recruit
// waits for the resignation to finish, so the status it returns carries the
// signal, and the leader choice then does not depend on when the snapshot was
// taken.
//
// observe runs on the Recruit goroutines while snapshot runs on the goroutine
// that builds proposals, so both take mu.
type recruitHealth struct {
	mu       sync.Mutex
	byPooler map[string]*multiorchdatapb.PoolerHealthState
}

func newRecruitHealth(healthByID map[string]*multiorchdatapb.PoolerHealthState) *recruitHealth {
	byPooler := make(map[string]*multiorchdatapb.PoolerHealthState, len(healthByID))
	maps.Copy(byPooler, healthByID)
	return &recruitHealth{byPooler: byPooler}
}

// observe records availability as the status of the pooler id. A nil
// availability, from a pooler that predates the field, keeps the snapshot's.
func (h *recruitHealth) observe(id *clustermetadatapb.ID, availability *clustermetadatapb.AvailabilityStatus) {
	if availability == nil {
		return
	}
	key := topoclient.ClusterIDString(id)
	h.mu.Lock()
	defer h.mu.Unlock()
	current, ok := h.byPooler[key]
	if !ok {
		return
	}
	updated := proto.Clone(current).(*multiorchdatapb.PoolerHealthState)
	updated.AvailabilityStatus = proto.Clone(availability).(*clustermetadatapb.AvailabilityStatus)
	h.byPooler[key] = updated
}

// snapshot returns the current health by pooler ID. The map is a copy, so a
// caller can read it while Recruit responses keep arriving.
func (h *recruitHealth) snapshot() map[string]*multiorchdatapb.PoolerHealthState {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]*multiorchdatapb.PoolerHealthState, len(h.byPooler))
	maps.Copy(out, h.byPooler)
	return out
}

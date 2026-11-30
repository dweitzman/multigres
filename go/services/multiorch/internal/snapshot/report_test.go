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

package snapshot

import (
	"testing"

	"github.com/stretchr/testify/assert"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

func TestReport_FillsLegacyPostgresStatusFact(t *testing.T) {
	standby := clustermetadatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
	primary := clustermetadatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY

	t.Run("older pooler without the fact", func(t *testing.T) {
		h := &PoolerHealthState{
			Status:             &multipoolermanagerdatapb.Status{PostgresStatus: standby},
			AvailabilityStatus: &clustermetadatapb.AvailabilityStatus{},
		}
		assert.Equal(t, standby, h.Report().Availability.GetFacts().GetPostgresStatus())
		assert.Nil(t, h.AvailabilityStatus.GetFacts(), "the stored report is not edited")
	})

	t.Run("older pooler without AvailabilityStatus", func(t *testing.T) {
		h := &PoolerHealthState{Status: &multipoolermanagerdatapb.Status{PostgresStatus: standby}}
		assert.Equal(t, standby, h.Report().Availability.GetFacts().GetPostgresStatus())
	})

	t.Run("a reported fact is kept", func(t *testing.T) {
		h := &PoolerHealthState{
			Status: &multipoolermanagerdatapb.Status{PostgresStatus: standby},
			AvailabilityStatus: &clustermetadatapb.AvailabilityStatus{
				Facts: &clustermetadatapb.AvailabilityFacts{PostgresStatus: primary},
			},
		}
		assert.Equal(t, primary, h.Report().Availability.GetFacts().GetPostgresStatus())
	})

	t.Run("unknown status leaves AvailabilityStatus absent", func(t *testing.T) {
		h := &PoolerHealthState{Status: &multipoolermanagerdatapb.Status{}}
		assert.Nil(t, h.Report().Availability)
	})

	t.Run("nil health", func(t *testing.T) {
		var h *PoolerHealthState
		assert.Nil(t, h.Report().Availability)
		assert.Nil(t, h.Report().Consensus)
	})
}

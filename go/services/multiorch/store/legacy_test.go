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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// TestApplyStatusFields_FillsLegacyFacts checks that facts older poolers report
// only in Status are filled where reports land, and that a fact a pooler
// reported is never overwritten.
func TestApplyStatusFields_FillsLegacyFacts(t *testing.T) {
	const (
		primary   = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY
		standby   = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
		promoting = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING
		starting  = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STARTING
	)
	apply := func(legacy multipoolermanagerdatapb.PostgresStatus, av *clustermetadatapb.AvailabilityStatus) *clustermetadatapb.AvailabilityFacts {
		h := &multiorchdatapb.PoolerHealthState{}
		applyStatusFields(h, &multipoolermanagerdatapb.StatusResponse{
			Status:             &multipoolermanagerdatapb.Status{PostgresStatus: legacy},
			AvailabilityStatus: av,
		}, timestamppb.Now())
		return h.GetAvailabilityStatus().GetFacts()
	}

	t.Run("older pooler without facts", func(t *testing.T) {
		facts := apply(primary, &clustermetadatapb.AvailabilityStatus{})
		assert.Equal(t, clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY, facts.GetRecoveryMode())
		assert.Nil(t, facts.PromoteRunning, "not PROMOTING: still unreported, never read as false")

		facts = apply(standby, nil)
		assert.Equal(t, clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY, facts.GetRecoveryMode(),
			"filled even without an AvailabilityStatus")
	})

	t.Run("an older pooler's PROMOTING becomes promote_running", func(t *testing.T) {
		facts := apply(promoting, nil)
		require.NotNil(t, facts.PromoteRunning)
		assert.True(t, facts.GetPromoteRunning())
		assert.Equal(t, clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN, facts.GetRecoveryMode())
	})

	t.Run("a current pooler's facts are kept", func(t *testing.T) {
		// Status says PROMOTING while pg_promote runs, but this pooler reports
		// its own facts, which win.
		facts := apply(promoting, &clustermetadatapb.AvailabilityStatus{Facts: &clustermetadatapb.AvailabilityFacts{
			RecoveryMode:   clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY,
			PromoteRunning: new(false),
		}})
		assert.Equal(t, clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY, facts.GetRecoveryMode())
		assert.False(t, facts.GetPromoteRunning())
	})

	t.Run("nothing to fill leaves AvailabilityStatus absent", func(t *testing.T) {
		assert.Nil(t, apply(starting, nil), "STARTING says nothing about recovery mode or Promote")
	})
}

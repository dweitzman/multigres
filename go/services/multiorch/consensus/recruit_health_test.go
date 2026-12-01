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
	"context"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
)

var resigningStatus = &clustermetadatapb.AvailabilityStatus{
	LeadershipStatus: &clustermetadatapb.LeadershipStatus{
		LeaderTerm: 5,
		Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
	},
}

func TestRecruitHealth(t *testing.T) {
	a := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "a"}
	b := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "b"}
	snapshotHealth := map[string]*multiorchdatapb.PoolerHealthState{
		topoclient.ClusterIDString(a): {},
		topoclient.ClusterIDString(b): {},
	}
	signalOf := func(h map[string]*multiorchdatapb.PoolerHealthState, id *clustermetadatapb.ID) clustermetadatapb.LeadershipSignal {
		return h[topoclient.ClusterIDString(id)].GetAvailabilityStatus().GetLeadershipStatus().GetSignal()
	}

	t.Run("a recruit response replaces the snapshot's availability status", func(t *testing.T) {
		h := newRecruitHealth(snapshotHealth)
		h.observe(a, resigningStatus)

		got := h.snapshot()
		assert.Equal(t, clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION, signalOf(got, a))
		assert.Equal(t, clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_UNKNOWN, signalOf(got, b))
		assert.Nil(t, snapshotHealth[topoclient.ClusterIDString(a)].GetAvailabilityStatus(),
			"the cohort snapshot the failover started from is not modified")
	})

	t.Run("a response without an availability status keeps the snapshot's", func(t *testing.T) {
		h := newRecruitHealth(map[string]*multiorchdatapb.PoolerHealthState{
			topoclient.ClusterIDString(a): {AvailabilityStatus: resigningStatus},
		})
		h.observe(a, nil)

		assert.Equal(t, clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION, signalOf(h.snapshot(), a))
	})

	t.Run("a pooler outside the cohort is ignored", func(t *testing.T) {
		h := newRecruitHealth(snapshotHealth)
		h.observe(&clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "other"}, resigningStatus)

		assert.Len(t, h.snapshot(), 2)
	})

	t.Run("a snapshot is not changed by later responses", func(t *testing.T) {
		h := newRecruitHealth(snapshotHealth)
		before := h.snapshot()
		h.observe(a, resigningStatus)

		assert.Equal(t, clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_UNKNOWN, signalOf(before, a))
	})
}

// TestAppointLeader_ResigningLeaderLosesTieFromRecruitResponse covers a planned
// failover that starts before the resigning leader publishes REQUESTING_DEMOTION:
// the cohort snapshot the failover starts from has no signal for either pooler,
// and both recruit at the same WAL position. The leader's Recruit response
// carries the signal, so the standby is appointed every time rather than the
// choice being a coin flip.
func TestAppointLeader_ResigningLeaderLosesTieFromRecruitResponse(t *testing.T) {
	old := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "old"}
	standby := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "standby"}
	rule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		LeaderId:         old,
		CohortMembers:    []*clustermetadatapb.ID{old, standby},
		DurabilityPolicy: topoclient.AtLeastN(2),
	}
	const lsn = "0/2000000"

	run := func(t *testing.T) *rpcclient.FakeClient {
		ctx := context.Background()
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
		fakeClient := rpcclient.NewFakeClient()
		ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
		t.Cleanup(func() { _ = ts.Close() })
		c := NewCoordinator(&clustermetadatapb.ID{
			Component: clustermetadatapb.ID_MULTIORCH, Cell: "zone1", Name: "test-coordinator",
		}, ts, fakeClient, logger)

		var shard []*multiorchdatapb.PoolerHealthState
		for _, id := range []*clustermetadatapb.ID{old, standby} {
			mp := createMockNode(fakeClient, id.Name, 5, lsn, true, rule)
			position := &clustermetadatapb.PoolerPosition{
				Lsn:      lsn,
				Position: &clustermetadatapb.RulePosition{Decision: rule},
			}
			mp.ConsensusStatus.Id = id
			mp.ConsensusStatus.CurrentPosition = position
			resp := &consensusdatapb.RecruitResponse{
				ConsensusStatus: &clustermetadatapb.ConsensusStatus{Id: id, CurrentPosition: position},
			}
			if id == old {
				resp.AvailabilityStatus = resigningStatus
			}
			fakeClient.RecruitResponses[topoclient.ComponentIDString(id)] = resp
			require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
			shard = append(shard, mp)
		}
		shardRef := &clustermetadatapb.ShardRef{Database: "postgres", TableGroup: "default", Shard: "0-inf"}
		require.NoError(t, c.AppointLeader(ctx, shardRef, shard, "LeaderUnhealthy"))
		return fakeClient
	}

	// With the signal missing from the choice, the old leader wins about half
	// the time, so this many rounds make a pass by luck vanishingly unlikely.
	for i := range 30 {
		fakeClient := run(t)
		_, oldPromoted := fakeClient.PromoteRequests[topoclient.ComponentIDString(old)]
		require.False(t, oldPromoted, "round %d: the resigning leader was appointed again", i)
		_, standbyPromoted := fakeClient.PromoteRequests[topoclient.ComponentIDString(standby)]
		require.True(t, standbyPromoted, "round %d: the standby is appointed", i)
	}
}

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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
)

// TestAppointLeader_RecruitsNoOneForAFutileFailover checks that a failover that
// can't finish is refused before any recruit is sent, since a recruit demotes the
// leader.
func TestAppointLeader_RecruitsNoOneForAFutileFailover(t *testing.T) {
	postgresDown := func(h *multiorchdatapb.PoolerHealthState) {
		h.Status.PostgresRunning, h.Status.PostgresReady = false, false
	}
	lastSeenAnHourAgo := func(h *multiorchdatapb.PoolerHealthState) {
		h.LastSeen = timestamppb.New(time.Now().Add(-time.Hour))
	}
	twoCells := &clustermetadatapb.DurabilityPolicy{
		QuorumType:    clustermetadatapb.QuorumType_QUORUM_TYPE_MULTI_CELL_AT_LEAST_N,
		RequiredCount: 2,
	}
	for _, tc := range []struct {
		name     string
		policy   *clustermetadatapb.DurabilityPolicy
		break1   func(*multiorchdatapb.PoolerHealthState) // follower-1, in the leader's cell
		break2   func(*multiorchdatapb.PoolerHealthState) // follower-2, in another cell
		recruits bool
	}{
		{name: "all healthy", policy: topoclient.AtLeastN(2), recruits: true},
		{name: "one follower's postgres is down", policy: topoclient.AtLeastN(2), break2: postgresDown, recruits: true},
		{name: "both followers' postgres is down", policy: topoclient.AtLeastN(2), break1: postgresDown, break2: postgresDown},
		{name: "both followers are gone", policy: topoclient.AtLeastN(2), break1: lastSeenAnHourAgo, break2: lastSeenAnHourAgo},
		{name: "the only member in the other cell is gone", policy: twoCells, break2: lastSeenAnHourAgo},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fakeClient := rpcclient.NewFakeClient()
			ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1", "zone2")
			defer ts.Close()
			c := NewCoordinator(&clustermetadatapb.ID{
				Component: clustermetadatapb.ID_MULTIORCH, Cell: "zone1", Name: "test-coordinator",
			}, ts, fakeClient, slog.New(slog.DiscardHandler))
			ids := []*clustermetadatapb.ID{
				{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "leader"},
				{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "follower-1"},
				{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone2", Name: "follower-2"},
			}
			rule := &clustermetadatapb.ShardRule{
				RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
				LeaderId:         ids[0],
				CohortMembers:    ids,
				DurabilityPolicy: tc.policy,
			}
			position := &clustermetadatapb.PoolerPosition{
				Lsn: "0/1000000", Position: &clustermetadatapb.RulePosition{Decision: rule},
			}
			var cohort []*multiorchdatapb.PoolerHealthState
			for i, id := range ids {
				h := createMockNode(fakeClient, id.Name, 5, position.Lsn, true, rule)
				h.Multipooler.Id = id
				h.ConsensusStatus.Id, h.ConsensusStatus.CurrentPosition = id, position
				if breakIt := []func(*multiorchdatapb.PoolerHealthState){nil, tc.break1, tc.break2}[i]; breakIt != nil {
					breakIt(h)
				}
				fakeClient.RecruitResponses[topoclient.ComponentIDString(id)] = &consensusdatapb.RecruitResponse{
					ConsensusStatus: &clustermetadatapb.ConsensusStatus{Id: id, CurrentPosition: position},
				}
				require.NoError(t, ts.CreateMultipooler(context.WithoutCancel(ctx), h.Multipooler))
				cohort = append(cohort, h)
			}
			err := c.AppointLeader(ctx, &clustermetadatapb.ShardRef{Database: "postgres", TableGroup: "default", Shard: "0-inf"}, cohort, "test")
			recruited := slices.ContainsFunc(fakeClient.GetCallLog(), func(call string) bool {
				return strings.HasPrefix(call, "Recruit(")
			})
			if tc.recruits {
				require.NoError(t, err)
				require.True(t, recruited)
				return
			}
			require.ErrorContains(t, err, "pre-vote failed")
			require.False(t, recruited, "no one should be recruited")
		})
	}
}

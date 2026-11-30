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
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

var updateDecisions = flag.Bool("update-decisions", false, "rewrite testdata/leader_decisions.golden")

// leaderCase is one point in the grid of leader states the decision table
// covers. Each field is one dimension.
type leaderCase struct {
	live      bool   // multiorch holds a fresh observation of the leader
	postgres  string // primary, standby, unknown
	wal       string // the leader's WAL rule: none, self-decided, self-proposed, own-change, other
	told      string // a rule told by RPC: none, or self-ahead (Promote's rule for term 6)
	promote   string // promote_running: running, idle, unreported (older pooler), legacy-promoting (older pooler reporting PROMOTING)
	leaving   bool   // the leader reports itself cohort-ineligible
	ruleFresh bool   // the shard's rule is younger than the promotion grace
	streaming bool   // both followers stream from the leader
}

func (c leaderCase) String() string {
	return fmt.Sprintf("live=%-5t pg=%-9s wal=%-13s told=%-9s promote=%-16s leaving=%-5t fresh=%-5t streaming=%-5t",
		c.live, c.postgres, c.wal, c.told, c.promote, c.leaving, c.ruleFresh, c.streaming)
}

// allLeaderCases enumerates every combination of the dimensions. A leaving
// leader is always replaced (an invariant), so the golden table leaves those
// states out; the invariants still check them.
func allLeaderCases(includeLeaving bool) []leaderCase {
	leavingValues := []bool{false}
	if includeLeaving {
		leavingValues = []bool{false, true}
	}
	var cases []leaderCase
	for _, live := range []bool{true, false} {
		for _, pg := range []string{"primary", "standby", "unknown"} {
			for _, wal := range []string{"none", "self-decided", "self-proposed", "own-change", "other"} {
				for _, told := range []string{"none", "self-ahead"} {
					for _, promote := range []string{"running", "idle", "unreported", "legacy-promoting"} {
						for _, leaving := range leavingValues {
							for _, fresh := range []bool{true, false} {
								for _, streaming := range []bool{false, true} {
									cases = append(cases, leaderCase{live, pg, wal, told, promote, leaving, fresh, streaming})
								}
							}
						}
					}
				}
			}
		}
	}
	return cases
}

// decisionTableNow is fixed so the table is the same on every run.
var decisionTableNow = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

var (
	dtShardRef  = &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "0"}
	dtLeader    = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "leader"}
	dtPrior     = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "prior"}
	dtFollower1 = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "follower-1"}
	dtFollower2 = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "follower-2"}
)

func dtRule(term int64, leader *clustermetadatapb.ID) *clustermetadatapb.ShardRule {
	return &clustermetadatapb.ShardRule{
		RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: term},
		LeaderId:      leader,
		CohortMembers: []*clustermetadatapb.ID{dtLeader, dtFollower1, dtFollower2},
		DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{
			QuorumType:    clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N,
			RequiredCount: 2,
		},
	}
}

// buildLeaderCase builds the shard snapshot for c: the shard's rule names the
// leader at term 5, with two followers, and c shapes the leader's own report.
func buildLeaderCase(c leaderCase) *snapshot.Shard {
	now := decisionTableNow
	ruleAge := time.Hour
	if c.ruleFresh {
		ruleAge = 5 * time.Second
	}
	shardRule := dtRule(5, dtLeader)
	shardRule.CreationTime = timestamppb.New(now.Add(-ruleAge))

	leader := &multiorchdatapb.PoolerHealthState{
		Multipooler: &clustermetadatapb.Multipooler{
			Id: dtLeader, ShardRef: dtShardRef, Hostname: "leader-host",
			PortMap: map[string]int32{"postgres": 5432},
		},
		Status:          &multipoolermanagerdatapb.Status{},
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{Id: dtLeader, CurrentPosition: &clustermetadatapb.PoolerPosition{Lsn: "0/1"}},
	}
	if c.live {
		leader.LastSeen = timestamppb.New(now)
		leader.Status.IsInitialized = true
	}
	switch c.wal {
	case "self-decided":
		leader.ConsensusStatus.CurrentPosition.Position = &clustermetadatapb.RulePosition{Decision: dtRule(5, dtLeader)}
	case "self-proposed":
		leader.ConsensusStatus.CurrentPosition.Position = &clustermetadatapb.RulePosition{Decision: dtRule(4, dtPrior), Proposal: dtRule(5, dtLeader)}
	case "own-change":
		// The leader's own rule change (e.g. adding a cohort member) waiting on
		// follower acks: same term and leader, next subterm.
		change := dtRule(5, dtLeader)
		change.RuleNumber.LeaderSubterm = 1
		leader.ConsensusStatus.CurrentPosition.Position = &clustermetadatapb.RulePosition{Decision: dtRule(5, dtLeader), Proposal: change}
	case "other":
		leader.ConsensusStatus.CurrentPosition.Position = &clustermetadatapb.RulePosition{Decision: dtRule(4, dtPrior)}
	}
	if c.told == "self-ahead" {
		// As in production: the coordinator recruited the leader for term 6 (it
		// accepted the revocation) and Promote recorded the outgoing decision
		// plus the new proposal, which becomes the shard's highest rule.
		proposal := dtRule(6, dtLeader)
		proposal.CreationTime = shardRule.GetCreationTime()
		leader.ConsensusStatus.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{
			Position: &clustermetadatapb.RulePosition{Decision: dtRule(5, dtLeader), Proposal: proposal},
		}
		leader.ConsensusStatus.TermRevocation = &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: 6,
			OutgoingRule:     &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		}
	}
	setCasePostgres(leader, c.postgres)
	setCasePromote(leader, c.promote)
	if c.leaving {
		setCaseLeaving(leader)
	}

	followers := []*multiorchdatapb.PoolerHealthState{dtFollower(dtFollower1, now, c.streaming), dtFollower(dtFollower2, now, c.streaming)}
	return newTestShard(&snapshot.Shard{
		ShardRef:           dtShardRef,
		Now:                now,
		AvailabilityPolicy: DefaultAvailabilityPolicy(),
		Poolers:            followers,
	}, &clustermetadatapb.RulePosition{Decision: shardRule}, leader)
}

func dtFollower(id *clustermetadatapb.ID, now time.Time, streaming bool) *multiorchdatapb.PoolerHealthState {
	f := &multiorchdatapb.PoolerHealthState{
		Multipooler: &clustermetadatapb.Multipooler{Id: id, ShardRef: dtShardRef},
		LastSeen:    timestamppb.New(now),
		Status:      &multipoolermanagerdatapb.Status{IsInitialized: true},
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id:              id,
			CurrentPosition: &clustermetadatapb.PoolerPosition{Lsn: "0/1"},
		},
	}
	if streaming {
		f.Status.ReplicationStatus = &multipoolermanagerdatapb.StandbyReplicationStatus{
			PrimaryConnInfo:    &multipoolermanagerdatapb.PrimaryConnInfo{Host: "leader-host", Port: 5432},
			LastReceiveLsn:     "0/1",
			WalReceiverStatus:  "streaming",
			LastMsgReceiveTime: timestamppb.New(now),
		}
	}
	return f
}

// decideLeaderCase runs the leader-replacement analyzer on c and renders its
// decision as one line.
func decideLeaderCase(t *testing.T, analyzer *LeaderNeedsReplacementAnalyzer, c leaderCase) string {
	t.Helper()
	sa := buildLeaderCase(c)
	problems, err := analyzer.Analyze(sa)
	require.NoError(t, err, "%s", c)
	if len(problems) == 0 {
		return "none"
	}
	var out []string
	for _, p := range problems {
		desc := strings.ReplaceAll(p.Description, sa.ShardRef.String(), "<shard>")
		out = append(out, fmt.Sprintf("%s refresh=%t: %s", p.Code, !p.SkipPreRecheckRefresh, desc))
	}
	return strings.Join(out, " | ")
}

// TestLeaderDecisionTable records the leader-replacement analyzer's decision for
// every combination of leader states in testdata/leader_decisions.golden. A
// change to the analyzer that changes any decision shows up as a diff there:
// review it, then rerun with -update-decisions.
func TestLeaderDecisionTable(t *testing.T) {
	analyzer := &LeaderNeedsReplacementAnalyzer{factory: newTestActionFactory()}
	var b strings.Builder
	for _, c := range allLeaderCases(false) {
		fmt.Fprintf(&b, "%s -> %s\n", c, decideLeaderCase(t, analyzer, c))
	}
	got := b.String()

	path := filepath.Join("testdata", "leader_decisions.golden")
	if *updateDecisions {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, []byte(got), 0o600))
		return
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "run with -update-decisions to create it")
	require.Equal(t, string(want), got, "leader decisions changed; review the diff, then rerun with -update-decisions")
}

// TestLeaderDecisionInvariants checks properties that must hold for every leader
// state in the decision table, so a regression in a combination nobody wrote a
// test for still fails.
func TestLeaderDecisionInvariants(t *testing.T) {
	analyzer := &LeaderNeedsReplacementAnalyzer{factory: newTestActionFactory()}
	for _, c := range allLeaderCases(true) {
		problems, err := analyzer.Analyze(buildLeaderCase(c))
		require.NoError(t, err, "%s", c)
		var failover *types.Problem
		for i := range problems {
			if problems[i].Code.IsFailoverProblem() {
				failover = &problems[i]
			}
		}
		holding := slices.ContainsFunc(problems, func(p types.Problem) bool {
			return p.Code == types.ProblemLeaderPromotionInProgress
		})

		if c.leaving {
			require.NotNil(t, failover, "a leaving leader is always replaced: %s", c)
			require.Equal(t, types.ProblemLeaderResigned, failover.Code, "%s", c)
			continue
		}
		healthyPrimary := c.live && c.postgres == "primary" && c.told == "none" && c.promote != "legacy-promoting" &&
			(c.wal == "self-decided" || c.wal == "own-change")
		if healthyPrimary {
			require.Nil(t, failover, "a live primary leading by its own WAL rule is never replaced: %s", c)
		}
		if holding {
			require.True(t, c.live && c.ruleFresh, "the promotion hold needs a live leader and never outlasts the grace: %s", c)
		}
		if failover != nil && failover.Code != types.ProblemLeaderResigned {
			require.False(t, failover.SkipPreRecheckRefresh, "only a leaving leader is replaced without a refresh: %s", c)
		}
		if failover != nil && c.promote == "unreported" {
			require.NotContains(t, failover.Description, "promotion stopped before finishing",
				"an older pooler never reports promote_running, so it can't be judged abandoned: %s", c)
		}
		if !c.live && failover != nil {
			require.NotContains(t, failover.Description, "can't accept writes",
				"a stale report can't convict the leader on what it says about itself: %s", c)
		}
	}
}

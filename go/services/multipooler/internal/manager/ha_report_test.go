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

package manager

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/ha"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus/consensustest"
)

// looksAbandoned reports whether a report shows a promotion of this pooler
// that can no longer finish: the rule recorded by RPC names it, its WAL lacks
// that rule, and no Promote is running. A coordinator may act on that, so a
// report must never show it while a Promote is still running or just finished.
func looksAbandoned(cs *clustermetadatapb.ConsensusStatus, av *clustermetadatapb.AvailabilityStatus) bool {
	recorded := commonconsensus.PossiblyUndecidedRule(cs.GetReplicationPrimary().GetPosition())
	if !commonconsensus.RuleNamesLeader(recorded, cs.GetId()) {
		return false
	}
	inWAL := commonconsensus.PossiblyUndecidedRule(cs.GetCurrentPosition().GetPosition())
	if commonconsensus.CompareRuleNumbers(inWAL.GetRuleNumber(), recorded.GetRuleNumber()) >= 0 {
		return false
	}
	return !av.GetFacts().GetPromoteRunning()
}

// TestPromote_ReportsPromoteRunning checks promote_running in the pooler's
// report through a Promote: set while it runs, on both sides of pg_promote, and
// clear once it ends, whether it succeeded or failed. It also checks the report
// against multiorch's interpretation (go/common/ha): an in-flight promotion must
// never read as a demoted or abandoned leader, which multiorch would answer
// with a competing recruit.
func TestPromote_ReportsPromoteRunning(t *testing.T) {
	selfID := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	otherPooler := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "other-pooler"}
	coordinator := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "zone1", Name: "orch"}
	req := &consensusdatapb.PromoteRequest{
		Proposal: &consensusdatapb.CoordinatorProposal{
			TermRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:       7,
				AcceptedCoordinatorId:  coordinator,
				CoordinatorInitiatedAt: recruitTS,
				OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 0, LeaderSubterm: 1},
			},
			ProposalLeader: &clustermetadatapb.PoolerAddress{Id: selfID, Host: "pg-primary.internal", PostgresPort: 5432},
			ProposedTransition: &clustermetadatapb.RulePosition{
				Decision: &clustermetadatapb.ShardRule{LeaderId: otherPooler, RuleNumber: &clustermetadatapb.RuleNumber{LeaderSubterm: 1}},
				Proposal: &clustermetadatapb.ShardRule{
					RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 7},
					LeaderId:      selfID,
					CohortMembers: []*clustermetadatapb.ID{selfID, otherPooler},
					CoordinatorId: coordinator,
					CreationTime:  ruleCreatedTS,
				},
			},
		},
	}
	// The outgoing rule names the other pooler, as in a failover.
	outgoing := func() *clustermetadatapb.PoolerPosition {
		pos := makeRulePosition(0)
		pos.Position.Decision.LeaderId = otherPooler
		pos.Position.Decision.RuleNumber.LeaderSubterm = 1
		return pos
	}
	setup := func(t *testing.T, rs *fakeRuleStore, mocks func(*mock.QueryService)) *MultipoolerManager {
		qs := mock.NewQueryService()
		mocks(qs)
		pm, tmpDir := setupManagerWithMockDB(t, qs, rs)
		consensustest.SeedTerm(t, tmpDir, req.GetProposal().GetTermRevocation())
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		return pm
	}
	// report is what Status publishes for HA decisions, with postgres's recovery
	// mode taken from the step rather than queried, so the mocks stay reserved
	// for Promote.
	report := func(ctx context.Context, pm *MultipoolerManager, mode clustermetadatapb.PostgresRecoveryMode) (*clustermetadatapb.ConsensusStatus, *clustermetadatapb.AvailabilityStatus) {
		cs, running := pm.consensusMgr.StatusForReport(ctx)
		return cs, pm.buildAvailabilityStatus(&clustermetadatapb.AvailabilityFacts{RecoveryMode: mode, PromoteRunning: &running})
	}
	blocker := func(cs *clustermetadatapb.ConsensusStatus, av *clustermetadatapb.AvailabilityStatus) ha.WriteBlocker {
		return ha.LeaderWriteBlocker(ha.PoolerReport{Consensus: cs, Availability: av})
	}
	const (
		inRecovery = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY
		primary    = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY
	)

	t.Run("succeeds", func(t *testing.T) {
		rs := &fakeRuleStore{pos: outgoing()}
		pm := setup(t, rs, expectLeaderPromoteMocks)
		var sawBefore, sawAfter bool
		rs.beforePromotionHook = func(ctx context.Context) {
			sawBefore = true
			cs, av := report(ctx, pm, inRecovery)
			assert.True(t, av.GetFacts().GetPromoteRunning(), "before pg_promote")
			assert.False(t, looksAbandoned(cs, av), "before pg_promote")
			assert.Equal(t, ha.WriteBlockerPromoting, blocker(cs, av), "before pg_promote")
		}
		rs.afterPromotionHook = func(ctx context.Context) {
			sawAfter = true
			cs, av := report(ctx, pm, primary)
			assert.True(t, av.GetFacts().GetPromoteRunning(), "after pg_promote, before the rule write")
			assert.False(t, looksAbandoned(cs, av), "after pg_promote, before the rule write")
			assert.Equal(t, ha.WriteBlockerPromoting, blocker(cs, av), "after pg_promote, before the rule write")
		}

		_, err := pm.Promote(t.Context(), req)
		require.NoError(t, err)
		require.True(t, sawBefore && sawAfter, "both promotion hooks should run")
		cs, av := report(t.Context(), pm, primary)
		require.NotNil(t, av.GetFacts().PromoteRunning, "always reported")
		assert.False(t, av.GetFacts().GetPromoteRunning(), "done")
		assert.False(t, looksAbandoned(cs, av), "promoted")
		assert.Equal(t, ha.WriteBlockerNone, blocker(cs, av), "promoted")
		// Control: once the rule is in its WAL, postgres in recovery is a real demotion.
		cs, av = report(t.Context(), pm, inRecovery)
		assert.Equal(t, ha.WriteBlockerPostgresStandby, blocker(cs, av), "demoted after promoting")
	})

	t.Run("fails before pg_promote", func(t *testing.T) {
		rs := &fakeRuleStore{pos: outgoing(), updateErr: errors.New("pre-promote GUC failed")}
		pm := setup(t, rs, func(m *mock.QueryService) {
			expectStandbyReadyMocks(m)
			m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
				mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
		})
		_, err := pm.Promote(t.Context(), req)
		require.ErrorContains(t, err, "promote failed: could not write rule")
		cs, av := report(t.Context(), pm, inRecovery)
		assert.False(t, av.GetFacts().GetPromoteRunning())
		assert.True(t, looksAbandoned(cs, av), "a failed Promote's recorded rule can't finish")
		assert.Equal(t, ha.WriteBlockerPromotionAbandoned, blocker(cs, av), "multiorch replaces it after a refresh")
	})
}

// TestHAReport_PromoteFinishingMidReportIsNotAbandoned finishes a Promote just
// after haReport reads the WAL: the rule lands in the WAL, the recorded rule
// becomes the decision, and Promote stops running. Because haReport reads the
// recorded rule and promote_running before the WAL, the report still shows the
// Promote running. Read the other way round, it would show a recorded rule
// missing from the WAL with no Promote running.
func TestHAReport_PromoteFinishingMidReportIsNotAbandoned(t *testing.T) {
	self := newLeaderAddress("test-pooler", "localhost", 5432)
	other := newLeaderAddress("other-pooler", "other-host", 5432)
	outgoing := ruleAtTermForLeader(other, 5)
	promoted := ruleAtTermForLeader(self, 6)

	m := mock.NewQueryService()
	m.AddQueryPattern("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}))
	rules := &fakeRuleStore{pos: &clustermetadatapb.PoolerPosition{
		Position: &clustermetadatapb.RulePosition{Decision: outgoing},
		Lsn:      "0/3000000",
	}}
	pm, _ := setupManagerWithMockDB(t, m, rules)

	lockCtx, err := pm.actionLock.Acquire(t.Context(), "test")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)
	// Promote has recorded the rule naming this pooler and is running.
	require.NoError(t, pm.consensusMgr.RecordTermPrimary(lockCtx, &clustermetadatapb.ReplicationPrimary{
		Position: &clustermetadatapb.RulePosition{Decision: outgoing, Proposal: promoted},
		Primary:  self,
	}))
	endPromote := pm.consensusMgr.BeginPromote()

	rules.observeHook = func() {
		rules.observeHook = nil
		rules.mu.Lock()
		rules.pos = &clustermetadatapb.PoolerPosition{Position: &clustermetadatapb.RulePosition{Decision: promoted}, Lsn: "0/3000100"}
		rules.mu.Unlock()
		require.NoError(t, pm.consensusMgr.RecordTermPrimary(lockCtx, &clustermetadatapb.ReplicationPrimary{
			Position: &clustermetadatapb.RulePosition{Decision: promoted},
			Primary:  self,
		}))
		endPromote()
	}

	cs, av := pm.haReport(t.Context())
	assert.False(t, looksAbandoned(cs, av), "a Promote that finished between the reads must not look abandoned")
}

// TestStatus_PostgresRecoveryMode checks the recovery-mode fact and the legacy
// Status.postgres_status derived from it, which older readers still use.
func TestStatus_PostgresRecoveryMode(t *testing.T) {
	tests := []struct {
		name       string
		inRecovery string // pg_is_in_recovery() result; "" if postgres can't be asked
		promoting  bool   // pg_promote is running
		starting   bool   // the pooler is starting postgres
		wantMode   clustermetadatapb.PostgresRecoveryMode
		wantLegacy multipoolermanagerdatapb.PostgresStatus
	}{
		{
			"primary", "f", false, false,
			clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY, multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY,
		},
		{
			"in recovery", "t", false, false,
			clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY, multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY,
		},
		{
			"promoting: the fact stays in recovery", "t", true, false,
			clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY, multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING,
		},
		{
			"unreachable", "", false, false,
			clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN, multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN,
		},
		{
			"starting: no lifecycle in the fact", "", false, true,
			clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN, multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STARTING,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := mock.NewQueryService()
			if tt.inRecovery != "" {
				m.AddQueryPattern("SELECT pg_is_in_recovery",
					mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{tt.inRecovery}}))
			} else {
				m.AddQueryPatternWithError("SELECT pg_is_in_recovery", errors.New("postgres unreachable"))
			}
			pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{pos: makeRulePosition(1)})
			pm.promotionInProgress.Store(tt.promoting)
			if tt.starting {
				ctx, err := pm.actionLock.Acquire(t.Context(), "test")
				require.NoError(t, err)
				defer pm.actionLock.Release(ctx)
				require.NoError(t, pm.actionLock.SetAction(ctx, multipoolermanagerdatapb.PostgresAction_POSTGRES_ACTION_STARTING))
			}

			mode := pm.observedRecoveryMode(t.Context())
			assert.Equal(t, tt.wantMode, mode)
			assert.Equal(t, tt.wantLegacy, pm.legacyPostgresStatus(mode))
		})
	}
}

// TestHAReport_ReportsFacts checks that a report always carries both facts:
// promote_running is reported even when false, so a reader can tell "not
// running" from an older pooler that doesn't report it.
func TestHAReport_ReportsFacts(t *testing.T) {
	m := mock.NewQueryService()
	m.AddQueryPattern("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}))
	pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{pos: makeRulePosition(1)})

	_, av := pm.haReport(t.Context())
	require.NotNil(t, av.GetFacts().PromoteRunning, "promote_running is always reported")
	assert.False(t, av.GetFacts().GetPromoteRunning())
	assert.Equal(t, clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY, av.GetFacts().GetRecoveryMode())
}

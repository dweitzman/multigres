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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

func transitionRule(term int64, leader string) *clustermetadatapb.ShardRule {
	return &clustermetadatapb.ShardRule{
		RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: term},
		LeaderId:   &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: leader},
	}
}

func TestRuleTransition_ZeroValueIsEmpty(t *testing.T) {
	var zero RuleTransition
	assert.True(t, zero.IsEmpty())
	assert.True(t, zero.IsDecided())
	assert.Nil(t, zero.Position())
	assert.Nil(t, zero.Decision())
	assert.Nil(t, zero.Proposal())
	assert.Nil(t, zero.PossiblyUndecidedRule())
	assert.Nil(t, zero.LeaderID())
	assert.Equal(t, "none", zero.String())
}

func TestRuleTransition_PhantomRuleNumbersAreEmpty(t *testing.T) {
	phantom := &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{}}
	for _, tt := range []struct {
		name  string
		pos   *clustermetadatapb.RulePosition
		empty bool
	}{
		{"nil position", nil, true},
		{"no rules", &clustermetadatapb.RulePosition{}, true},
		{"phantom 0.0 decision", &clustermetadatapb.RulePosition{Decision: phantom}, true},
		{"phantom decision and proposal", &clustermetadatapb.RulePosition{Decision: phantom, Proposal: phantom}, true},
		{"decision without a rule number", &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{}}, true},
		{"real decision", &clustermetadatapb.RulePosition{Decision: transitionRule(1, "a")}, false},
		{"real proposal only", &clustermetadatapb.RulePosition{Proposal: transitionRule(1, "a")}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.empty, NewRuleTransition(tt.pos).IsEmpty())
		})
	}
}

func TestRuleTransition_Decided(t *testing.T) {
	pos := &clustermetadatapb.RulePosition{Decision: transitionRule(5, "a")}
	tr := NewRuleTransition(pos)

	assert.False(t, tr.IsEmpty())
	assert.True(t, tr.IsDecided())
	assert.Same(t, pos, tr.Position())
	assert.Same(t, pos.Decision, tr.Decision())
	assert.Nil(t, tr.Proposal())
	assert.Same(t, pos.Decision, tr.PossiblyUndecidedRule())
	assert.Equal(t, "a", tr.LeaderID().GetName())
	assert.Equal(t, "5.0", tr.String())
}

func TestRuleTransition_UndecidedNamesTheProposal(t *testing.T) {
	pos := &clustermetadatapb.RulePosition{Decision: transitionRule(5, "old"), Proposal: transitionRule(6, "new")}
	tr := NewRuleTransition(pos)

	assert.False(t, tr.IsDecided())
	assert.Same(t, pos.Decision, tr.Decision())
	assert.Same(t, pos.Proposal, tr.Proposal())
	assert.Same(t, pos.Proposal, tr.PossiblyUndecidedRule())
	assert.Equal(t, "new", tr.LeaderID().GetName())
	assert.Equal(t, "old", tr.Decision().GetLeaderId().GetName())
	assert.Equal(t, "5.0 proposal=6.0", tr.String())
}

func TestRuleTransition_PhantomProposalCountsAsDecided(t *testing.T) {
	// A proposal whose rule number is the {0,0} sentinel is not a real proposal.
	pos := &clustermetadatapb.RulePosition{
		Decision: transitionRule(5, "a"),
		Proposal: &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{}},
	}
	tr := NewRuleTransition(pos)
	assert.True(t, tr.IsDecided())
	assert.Same(t, pos.Decision, tr.PossiblyUndecidedRule())
}

func TestRuleTransition_Compare(t *testing.T) {
	decided5 := NewRuleTransition(&clustermetadatapb.RulePosition{Decision: transitionRule(5, "a")})
	decided6 := NewRuleTransition(&clustermetadatapb.RulePosition{Decision: transitionRule(6, "a")})
	decided5Proposing6 := NewRuleTransition(&clustermetadatapb.RulePosition{Decision: transitionRule(5, "a"), Proposal: transitionRule(6, "b")})

	assert.Negative(t, decided5.Compare(decided6))
	assert.Positive(t, decided6.Compare(decided5))
	assert.Zero(t, decided5.Compare(decided5))
	// The same decision with a proposal is further along than the bare decision.
	assert.Positive(t, decided5Proposing6.Compare(decided5))
	// A settled decision outranks another position's proposal alone.
	assert.Positive(t, decided6.Compare(decided5Proposing6))
}

func TestRuleTransition_IsRevokedByMatchesIsRuleRevoked(t *testing.T) {
	revocation := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm: 6,
		OutgoingRule:     &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
	}
	for _, tt := range []struct {
		name string
		pos  *clustermetadatapb.RulePosition
	}{
		{"nil", nil},
		{"below the term", &clustermetadatapb.RulePosition{Decision: transitionRule(5, "a")}},
		{"at the term", &clustermetadatapb.RulePosition{Decision: transitionRule(6, "a")}},
		{"proposal at term", &clustermetadatapb.RulePosition{Decision: transitionRule(5, "a"), Proposal: transitionRule(6, "b")}},
		{"proposal below", &clustermetadatapb.RulePosition{Decision: transitionRule(4, "a"), Proposal: transitionRule(5, "b")}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, IsRuleRevoked(tt.pos, revocation), NewRuleTransition(tt.pos).IsRevokedBy(revocation))
		})
	}
	assert.False(t, NewRuleTransition(&clustermetadatapb.RulePosition{Decision: transitionRule(5, "a")}).IsRevokedBy(nil))
}

func TestRuleTransition_Sources(t *testing.T) {
	self := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "self"}
	wal := &clustermetadatapb.RulePosition{Decision: transitionRule(5, "old")}
	recorded := &clustermetadatapb.RulePosition{Decision: transitionRule(5, "old"), Proposal: transitionRule(6, "self")}
	cs := &clustermetadatapb.ConsensusStatus{
		Id:                 self,
		CurrentPosition:    &clustermetadatapb.PoolerPosition{Position: wal},
		ReplicationPrimary: &clustermetadatapb.ReplicationPrimary{Position: recorded},
	}

	assert.Same(t, wal, WALTransition(cs).Position(), "the WAL rule is the pooler's own position")
	assert.Equal(t, 0, IntendedTransition(cs).Compare(NewRuleTransition(recorded)), "told a newer rule: that is the intended one")
	assert.Positive(t, IntendedTransition(cs).Compare(WALTransition(cs)), "intended ahead of the WAL: told but not yet written")
	assert.Equal(t, ConsensusRoleObserver, WALTransition(cs).RoleOf(self), "its WAL doesn't name it")
	assert.Equal(t, ConsensusRoleLeader, IntendedTransition(cs).RoleOf(self), "it believes it leads")

	cs.ReplicationPrimary = nil
	assert.Equal(t, 0, IntendedTransition(cs).Compare(WALTransition(cs)), "told nothing newer: intended is the WAL rule")
}

func TestRuleTransition_RoleOf(t *testing.T) {
	member := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "member"}
	rule := transitionRule(5, "leader")
	rule.CohortMembers = []*clustermetadatapb.ID{rule.GetLeaderId(), member}
	tr := NewRuleTransition(&clustermetadatapb.RulePosition{Decision: rule})

	assert.Equal(t, ConsensusRoleLeader, tr.RoleOf(rule.GetLeaderId()))
	assert.Equal(t, ConsensusRoleFollower, tr.RoleOf(member))
	assert.Equal(t, ConsensusRoleObserver, tr.RoleOf(&clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "other"}))
	assert.Equal(t, ConsensusRoleObserver, tr.RoleOf(nil))
}

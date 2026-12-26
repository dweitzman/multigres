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
	assert.Nil(t, zero.IntendedLeaderID())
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
	assert.Equal(t, "a", tr.IntendedLeaderID().GetName())
	assert.Equal(t, "5.0", tr.String())
}

func TestRuleTransition_UndecidedNamesTheProposal(t *testing.T) {
	pos := &clustermetadatapb.RulePosition{Decision: transitionRule(5, "old"), Proposal: transitionRule(6, "new")}
	tr := NewRuleTransition(pos)

	assert.False(t, tr.IsDecided())
	assert.Same(t, pos.Decision, tr.Decision())
	assert.Same(t, pos.Proposal, tr.Proposal())
	assert.Same(t, pos.Proposal, tr.PossiblyUndecidedRule())
	assert.Equal(t, "new", tr.IntendedLeaderID().GetName())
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

	assert.Negative(t, decided5.CompareAuthority(decided6))
	assert.Positive(t, decided6.CompareAuthority(decided5))
	assert.Zero(t, decided5.CompareAuthority(decided5))
	// The same decision with a proposal is further along than the bare decision.
	assert.Positive(t, decided5Proposing6.CompareAuthority(decided5))
	// A settled decision outranks another position's proposal alone.
	assert.Positive(t, decided6.CompareAuthority(decided5Proposing6))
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

func TestRuleTransition_WritePolicy(t *testing.T) {
	a, b, c := poolerIDs.zone1.a, poolerIDs.zone1.b, poolerIDs.zone1.c
	three := makeRule(ruleNum(5, 0), atLeast(2), a, b, c)
	unknown := &clustermetadatapb.DurabilityPolicy{QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_UNKNOWN}

	for _, tt := range []struct {
		name       string
		decision   *clustermetadatapb.ShardRule
		proposal   *clustermetadatapb.ShardRule
		wantPolicy DurabilityPolicy
		wantCohort []*clustermetadatapb.ID
		wantErr    string
	}{
		{
			name:     "a decided rule: its own policy",
			decision: three, wantPolicy: AtLeastNPolicy{N: 2}, wantCohort: three.CohortMembers,
		},
		{
			name:     "a shrinking cohort: the new, smaller one",
			decision: three, proposal: makeRule(ruleNum(5, 1), atLeast(2), a, b),
			wantPolicy: AtLeastNPolicy{N: 2}, wantCohort: []*clustermetadatapb.ID{a, b},
		},
		{
			name:     "a growing cohort: the old, smaller one",
			decision: makeRule(ruleNum(5, 0), atLeast(2), a, b), proposal: makeRule(ruleNum(5, 1), atLeast(2), a, b, c),
			wantPolicy: AtLeastNPolicy{N: 2}, wantCohort: []*clustermetadatapb.ID{a, b},
		},
		{
			name:     "a changing count: the larger one",
			decision: three, proposal: makeRule(ruleNum(5, 1), atLeast(1), a, b, c),
			wantPolicy: AtLeastNPolicy{N: 2}, wantCohort: three.CohortMembers,
		},
		{
			name:     "a change no one policy covers",
			decision: three, proposal: makeRule(ruleNum(5, 1), atLeast(1), a, b),
			wantErr: "unsupported leader-led rule change: both N and cohort changed simultaneously",
		},
		{
			name:    "no rule",
			wantErr: "failed to parse durability policy from decision: durability policy is nil",
		},
		{
			name:     "a decision with an unknown policy",
			decision: makeRule(ruleNum(5, 0), unknown, a, b, c),
			wantErr:  "failed to parse durability policy from decision: unsupported quorum type: QUORUM_TYPE_UNKNOWN",
		},
		{
			name:     "a proposal without a policy",
			decision: three, proposal: makeRule(ruleNum(5, 1), nil, a, b, c),
			wantErr: "failed to parse durability policy from rule: durability policy is nil",
		},
		{
			name:     "a proposal with an unknown policy",
			decision: three, proposal: makeRule(ruleNum(5, 1), unknown, a, b, c),
			wantErr: "failed to parse durability policy from rule: unsupported quorum type: QUORUM_TYPE_UNKNOWN",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewRuleTransition(&clustermetadatapb.RulePosition{Decision: tt.decision, Proposal: tt.proposal}).WritePolicy()
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantPolicy, got.Policy)
			assert.Equal(t, tt.wantCohort, got.Cohort)
		})
	}
}

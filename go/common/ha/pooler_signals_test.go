// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ha

import (
	"testing"

	"github.com/stretchr/testify/assert"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

func TestCohortIneligible(t *testing.T) {
	tests := []struct {
		name string
		av   *clustermetadatapb.AvailabilityStatus
		want bool
	}{
		{
			name: "nil availability status (older pooler) treated as eligible",
			av:   nil,
			want: false,
		},
		{
			name: "availability status with no cohort eligibility field treated as eligible",
			av:   &clustermetadatapb.AvailabilityStatus{},
			want: false,
		},
		{
			name: "UNKNOWN signal (default) treated as eligible",
			av: &clustermetadatapb.AvailabilityStatus{
				CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
					Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_UNKNOWN,
				},
			},
			want: false,
		},
		{
			name: "ELIGIBLE returns false",
			av: &clustermetadatapb.AvailabilityStatus{
				CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
					Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE,
				},
			},
			want: false,
		},
		{
			name: "INELIGIBLE returns true",
			av: &clustermetadatapb.AvailabilityStatus{
				CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
					Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
				},
			},
			want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, CohortIneligible(PoolerReport{Availability: tc.av}))
		})
	}
}

// poolerWithLeaderTerm builds a report whose ConsensusStatus has
// the given primary term. Used to construct fixtures that exercise the
// staleness check on REQUESTING_DEMOTION.
func poolerWithLeaderTerm(t *testing.T, primaryTerm int64) PoolerReport {
	t.Helper()
	id := &clustermetadatapb.ID{Name: "mp1"}
	return PoolerReport{
		Consensus: &clustermetadatapb.ConsensusStatus{
			Id: id,
			CurrentPosition: &clustermetadatapb.PoolerPosition{
				Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
					LeaderId: id,
					RuleNumber: &clustermetadatapb.RuleNumber{
						CoordinatorTerm: primaryTerm,
					},
				}},
			},
		},
	}
}

// poolerWithLeaderTermViaProposal builds a report whose decision
// is at a different (stale) term but whose outstanding proposal is at
// primaryTerm — e.g. a self-promotion whose write reached WAL but wasn't
// marked decided yet.
func poolerWithLeaderTermViaProposal(t *testing.T, primaryTerm int64) PoolerReport {
	t.Helper()
	id := &clustermetadatapb.ID{Name: "mp1"}
	return PoolerReport{
		Consensus: &clustermetadatapb.ConsensusStatus{
			Id: id,
			CurrentPosition: &clustermetadatapb.PoolerPosition{
				Position: &clustermetadatapb.RulePosition{
					Decision: &clustermetadatapb.ShardRule{LeaderId: id, RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: primaryTerm - 1}},
					Proposal: &clustermetadatapb.ShardRule{LeaderId: id, RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: primaryTerm}},
				},
			},
		},
	}
}

func TestLeaderLeaving(t *testing.T) {
	t.Run("empty report returns false", func(t *testing.T) {
		assert.False(t, LeaderLeaving(PoolerReport{}))
	})

	t.Run("no AvailabilityStatus returns false", func(t *testing.T) {
		p := poolerWithLeaderTerm(t, 5)
		assert.False(t, LeaderLeaving(p))
	})

	t.Run("AvailabilityStatus with no signals returns false", func(t *testing.T) {
		p := poolerWithLeaderTerm(t, 5)
		p.Availability = &clustermetadatapb.AvailabilityStatus{}
		assert.False(t, LeaderLeaving(p))
	})

	t.Run("REQUESTING_DEMOTION with matching term returns true", func(t *testing.T) {
		p := poolerWithLeaderTerm(t, 5)
		p.Availability = &clustermetadatapb.AvailabilityStatus{
			LeadershipStatus: &clustermetadatapb.LeadershipStatus{
				LeaderTerm: 5,
				Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
			},
		}
		assert.True(t, LeaderLeaving(p))
	})

	t.Run("REQUESTING_DEMOTION with term matching an undecided proposal returns true", func(t *testing.T) {
		// The signal's term matches primaryTerm via the pooler's outstanding
		// proposal (decision is one term behind) — a self-promotion that
		// crashed before its own write was confirmed decided must still be
		// recognized.
		p := poolerWithLeaderTermViaProposal(t, 5)
		p.Availability = &clustermetadatapb.AvailabilityStatus{
			LeadershipStatus: &clustermetadatapb.LeadershipStatus{
				LeaderTerm: 5,
				Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
			},
		}
		assert.True(t, LeaderLeaving(p))
	})

	t.Run("REQUESTING_DEMOTION with stale term returns false", func(t *testing.T) {
		// Signal carries term 3 but node's current primary term is 5 — stale.
		p := poolerWithLeaderTerm(t, 5)
		p.Availability = &clustermetadatapb.AvailabilityStatus{
			LeadershipStatus: &clustermetadatapb.LeadershipStatus{
				LeaderTerm: 3,
				Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
			},
		}
		assert.False(t, LeaderLeaving(p))
	})

	t.Run("LeadershipSignal_ACTIVE returns false even at matching term", func(t *testing.T) {
		p := poolerWithLeaderTerm(t, 5)
		p.Availability = &clustermetadatapb.AvailabilityStatus{
			LeadershipStatus: &clustermetadatapb.LeadershipStatus{
				LeaderTerm: 5,
				Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_ACTIVE,
			},
		}
		assert.False(t, LeaderLeaving(p))
	})

	t.Run("CohortEligibility INELIGIBLE returns true even without leadership signal", func(t *testing.T) {
		// Graceful-shutdown path: the pooler advertises INELIGIBLE without
		// touching LeadershipStatus, and the analyzer must still trigger
		// replacement.
		p := poolerWithLeaderTerm(t, 5)
		p.Availability = &clustermetadatapb.AvailabilityStatus{
			CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
				Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
			},
		}
		assert.True(t, LeaderLeaving(p))
	})

	t.Run("CohortEligibility INELIGIBLE returns true regardless of term", func(t *testing.T) {
		// Cohort eligibility is not term-gated, unlike REQUESTING_DEMOTION.
		p := poolerWithLeaderTerm(t, 0)
		p.Availability = &clustermetadatapb.AvailabilityStatus{
			CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
				Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
			},
		}
		assert.True(t, LeaderLeaving(p))
	})

	t.Run("CohortEligibility ELIGIBLE returns false", func(t *testing.T) {
		p := poolerWithLeaderTerm(t, 5)
		p.Availability = &clustermetadatapb.AvailabilityStatus{
			CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
				Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE,
			},
		}
		assert.False(t, LeaderLeaving(p))
	})
}

func TestPrefersNotToLead(t *testing.T) {
	requesting := func(term int64) *clustermetadatapb.AvailabilityStatus {
		return &clustermetadatapb.AvailabilityStatus{LeadershipStatus: &clustermetadatapb.LeadershipStatus{
			LeaderTerm: term, Signal: clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
		}}
	}
	assert.False(t, PrefersNotToLead(PoolerReport{}), "no report states no preference")
	assert.False(t, PrefersNotToLead(PoolerReport{Availability: &clustermetadatapb.AvailabilityStatus{}}))
	assert.True(t, PrefersNotToLead(PoolerReport{Availability: &clustermetadatapb.AvailabilityStatus{
		Intent: &clustermetadatapb.AvailabilityIntent{LeadershipPreference: clustermetadatapb.LeadershipPreference_LEADERSHIP_PREFERENCE_PREFER_NOT},
	}}))
	assert.True(t, PrefersNotToLead(poolerWithAvailability(poolerWithLeaderTerm(t, 5), requesting(3))),
		"older pooler (no intent): REQUESTING_DEMOTION counts, for any term")

	declaresIntent := requesting(5)
	declaresIntent.Intent = &clustermetadatapb.AvailabilityIntent{}
	assert.False(t, PrefersNotToLead(poolerWithAvailability(poolerWithLeaderTerm(t, 5), declaresIntent)),
		"a pooler that declares intent is judged by its preference alone, not REQUESTING_DEMOTION")
	assert.False(t, PrefersNotToLead(poolerWithAvailability(poolerWithLeaderTerm(t, 5), &clustermetadatapb.AvailabilityStatus{
		LeadershipStatus: &clustermetadatapb.LeadershipStatus{LeaderTerm: 5, Signal: clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_ACTIVE},
	})))
}

func poolerWithAvailability(r PoolerReport, av *clustermetadatapb.AvailabilityStatus) PoolerReport {
	r.Availability = av
	return r
}

func TestLeaderWriteBlocker(t *testing.T) {
	self := &clustermetadatapb.ID{Name: "mp1"}
	other := &clustermetadatapb.ID{Name: "mp2"}
	rule := func(term int64, leader *clustermetadatapb.ID) *clustermetadatapb.ShardRule {
		return &clustermetadatapb.ShardRule{LeaderId: leader, RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: term}}
	}
	const (
		standby = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY
		primary = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY
		unknown = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN
	)
	// running and idle are what current poolers report; older poolers report
	// nothing (nil).
	running, idle := new(true), new(false)
	report := func(wal, rpc *clustermetadatapb.RulePosition, pg clustermetadatapb.PostgresRecoveryMode, promoteRunning *bool) PoolerReport {
		cs := &clustermetadatapb.ConsensusStatus{Id: self, CurrentPosition: &clustermetadatapb.PoolerPosition{Position: wal}}
		if rpc != nil {
			cs.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: rpc}
		}
		return PoolerReport{
			Consensus: cs,
			Availability: &clustermetadatapb.AvailabilityStatus{Facts: &clustermetadatapb.AvailabilityFacts{
				RecoveryMode: pg, PromoteRunning: promoteRunning,
			}},
		}
	}
	otherLeads := &clustermetadatapb.RulePosition{Decision: rule(5, other)}
	selfLeads := &clustermetadatapb.RulePosition{Decision: rule(5, self)}
	selfProposed := &clustermetadatapb.RulePosition{Decision: rule(4, self), Proposal: rule(5, self)}
	// As the coordinator sends it: the outgoing decision plus the new proposal.
	toldToLead := &clustermetadatapb.RulePosition{Decision: rule(5, other), Proposal: rule(6, self)}
	// A leader's own rule change, e.g. adding a cohort member: same term and
	// leader, next subterm.
	cohortChange := &clustermetadatapb.RulePosition{
		Decision: rule(5, self),
		Proposal: &clustermetadatapb.ShardRule{LeaderId: self, RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5, LeaderSubterm: 1}},
	}

	tests := []struct {
		name string
		r    PoolerReport
		want WriteBlocker
	}{
		{"nothing reported", PoolerReport{}, WriteBlockerNone},
		{"leader, postgres a primary", report(selfLeads, nil, primary, idle), WriteBlockerNone},
		// Unknown postgres (down, starting, unreachable) is a readiness question,
		// judged elsewhere.
		{"leader, postgres unknown", report(selfLeads, nil, unknown, idle), WriteBlockerNone},

		{"rule in its WAL, postgres a standby", report(selfLeads, nil, standby, idle), WriteBlockerPostgresStandby},
		// Only a primary writes a proposal, so this Promote ended after pg_promote
		// and postgres was then demoted; nothing will decide the proposal.
		{"proposal in its WAL, no Promote running, postgres a standby", report(selfProposed, nil, standby, idle), WriteBlockerPromotionAbandoned},
		// Held, bounded by the grace, like any running Promote.
		{"proposal in its WAL, Promote running, postgres a standby", report(selfProposed, nil, standby, running), WriteBlockerPromoting},

		{"told to lead, Promote running", report(otherLeads, toldToLead, standby, running), WriteBlockerPromoting},
		{"told to lead, no Promote running", report(otherLeads, toldToLead, standby, idle), WriteBlockerPromotionAbandoned},
		{"re-promoted at a higher term", report(selfLeads, &clustermetadatapb.RulePosition{Decision: rule(5, self), Proposal: rule(6, self)}, primary, running), WriteBlockerPromoting},
		{"proposal in its WAL, Promote running", report(toldToLead, toldToLead, primary, running), WriteBlockerPromoting},
		// Postgres promoted; the rule waits on followers, which the
		// quorum-progress checks judge.
		{"proposal in its WAL, no Promote running, postgres a primary", report(toldToLead, toldToLead, primary, idle), WriteBlockerNone},
		{"own rule change waiting on followers", report(cohortChange, nil, primary, idle), WriteBlockerNone},
		// Nothing will write a rule that is only recorded once Promote ends.
		{"told to lead, rule never written, postgres a primary", report(otherLeads, toldToLead, primary, idle), WriteBlockerPromotionAbandoned},
		{"decided in its WAL", report(&clustermetadatapb.RulePosition{Decision: rule(6, self)}, &clustermetadatapb.RulePosition{Decision: rule(6, self)}, primary, idle), WriteBlockerNone},

		// Older poolers report PROMOTING only during pg_promote and never
		// promote_running, so they are judged as before the fact existed.
		// multiorch maps an older pooler's PROMOTING to promote_running, with the
		// recovery mode unknown.
		{"older pooler during pg_promote", report(otherLeads, toldToLead, unknown, running), WriteBlockerPromoting},
		{"older pooler after pg_promote, rule not yet written", report(otherLeads, toldToLead, primary, nil), WriteBlockerNone},
		{"older pooler told to lead, postgres a standby", report(otherLeads, toldToLead, standby, nil), WriteBlockerPostgresStandby},

		{"never told it leads, postgres a standby", report(otherLeads, nil, standby, idle), WriteBlockerPostgresStandby},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, LeaderWriteBlocker(tc.r))
		})
	}

	t.Run("the same leader re-promoted at a higher term", func(t *testing.T) {
		// Recruited for term 6 (its term-5 rule revoked, postgres restarted as a
		// standby), then told it leads again.
		r := report(selfLeads, &clustermetadatapb.RulePosition{Decision: rule(5, self), Proposal: rule(6, self)}, standby, running)
		r.Consensus.TermRevocation = &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: 6,
			OutgoingRule:     &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		}
		assert.Equal(t, WriteBlockerPromoting, LeaderWriteBlocker(r), "Promote running")
		r.Availability.Facts.PromoteRunning = idle
		assert.Equal(t, WriteBlockerPromotionAbandoned, LeaderWriteBlocker(r), "Promote stopped")
	})

	t.Run("a leader recruited by a coordinator is a standby", func(t *testing.T) {
		// Recruiting the leader makes its postgres a standby while a coordinator
		// replaces it.
		r := report(selfLeads, nil, standby, idle)
		r.Consensus.TermRevocation = &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: 6,
			OutgoingRule:     &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		}
		assert.Equal(t, WriteBlockerPostgresStandby, LeaderWriteBlocker(r))
	})
}

func TestLeaderCanWrite(t *testing.T) {
	self := &clustermetadatapb.ID{Name: "mp1"}
	leads := &clustermetadatapb.ConsensusStatus{Id: self, CurrentPosition: &clustermetadatapb.PoolerPosition{
		Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
			LeaderId: self, RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		}},
	}}
	report := func(pg clustermetadatapb.PostgresRecoveryMode) PoolerReport {
		return PoolerReport{Consensus: leads, Availability: &clustermetadatapb.AvailabilityStatus{
			Facts: &clustermetadatapb.AvailabilityFacts{RecoveryMode: pg, PromoteRunning: new(false)},
		}}
	}
	assert.True(t, LeaderCanWrite(report(clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY)))
	assert.False(t, LeaderCanWrite(report(clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY)))
	assert.False(t, LeaderCanWrite(report(clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN)), "not known to be a primary")

	promoting := report(clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY)
	promoting.Consensus = &clustermetadatapb.ConsensusStatus{Id: self, ReplicationPrimary: &clustermetadatapb.ReplicationPrimary{
		Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
			LeaderId: self, RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 6},
		}},
	}}
	promoting.Availability.Facts.PromoteRunning = new(true)
	assert.False(t, LeaderCanWrite(promoting), "a Promote still running blocks writes")

	leaving := report(clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY)
	leaving.Availability.CohortEligibilityStatus = &clustermetadatapb.CohortEligibilityStatus{
		Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
	}
	assert.True(t, LeaderCanWrite(leaving), "a leaving leader can still write until it steps down")
}

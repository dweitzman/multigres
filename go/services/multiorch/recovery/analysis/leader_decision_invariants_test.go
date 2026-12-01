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
	"os"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

// leaderInvariant is a property every leader decision must have.
type leaderInvariant struct {
	name string
	// holds reports whether the decision for c has the property.
	holds func(c leaderCase, problems []types.Problem) bool
	// knownBug, when set, matches the cases the analyzer gets wrong today, with
	// a TODO. The test requires exactly those cases to violate the invariant, so
	// a new violation fails and so does a fix that leaves knownBug in place.
	knownBug func(c leaderCase) bool
}

// failoverProblem returns the problem that would replace the leader, or nil.
func failoverProblem(problems []types.Problem) *types.Problem {
	for i := range problems {
		if problems[i].Code.IsFailoverProblem() {
			return &problems[i]
		}
	}
	return nil
}

func hasCode(problems []types.Problem, code types.ProblemCode) bool {
	return slices.ContainsFunc(problems, func(p types.Problem) bool { return p.Code == code })
}

var leaderInvariants = []leaderInvariant{
	{
		name: "a leader that steps down is replaced without waiting for a fresh report",
		holds: func(c leaderCase, problems []types.Problem) bool {
			if c.stepDown != stepDownIneligible && c.stepDown != stepDownRequested && !c.tombstoned {
				return true
			}
			p := failoverProblem(problems)
			return p != nil && p.Code == types.ProblemLeaderResigned && p.SkipPreRecheckRefresh
		},
	},
	{
		name: "a running Promote under a fresh rule is held, not replaced",
		holds: func(c leaderCase, problems []types.Problem) bool {
			promoting := c.observed && c.situation.toldToLead() && c.postgres.promoteRunning() && c.ruleFresh &&
				c.stepDown == stepDownNone && !c.tombstoned
			return !promoting || (failoverProblem(problems) == nil && hasCode(problems, types.ProblemLeaderPromotionInProgress))
		},
	},
	{
		name: "a promotion that can't finish is never held",
		holds: func(c leaderCase, problems []types.Problem) bool {
			abandoned := c.situation.toldToLead() && !c.postgres.promoteRunning()
			return !abandoned || !hasCode(problems, types.ProblemLeaderPromotionInProgress)
		},
	},
	{
		name: "a leader that stopped committing writes under a long-proposed rule is replaced",
		holds: func(c leaderCase, problems []types.Problem) bool {
			stuck := c.quorumCommit == qcStale && !c.ruleFresh && c.stepDown == stepDownNone && !c.tombstoned
			return !stuck || failoverProblem(problems) != nil
		},
		// TODO: bound the undecided-rule exemption in quorumCommitStuckCause. WAL
		// arriving at followers excuses a stale quorum commit only while a
		// promotion's backlog drains; a proposal that is never decided keeps the
		// leader forever.
		knownBug: func(c leaderCase) bool {
			return c.quorumCommit == qcStale && c.situation == sitOwnChangePending && c.walArriving
		},
	},
	{
		name: "a leader its cohort is cut off from, enough to revoke its term, is replaced or reported stuck",
		holds: func(c leaderCase, problems []types.Problem) bool {
			if !cohortCutOff(c) || c.stepDown != stepDownNone || c.tombstoned {
				return true
			}
			return failoverProblem(problems) != nil || hasCode(problems, types.ProblemShardStuck)
		},
		// TODO: judge an observed leader by whether it can reach a commit quorum,
		// not only by its own health, as an unobserved one already is.
		knownBug: func(c leaderCase) bool {
			keptOnOwnHealth := c.postgres == pgPrimary || c.postgres == pgUnresponsiveBriefly
			return cohortCutOff(c) && c.observed && keptOnOwnHealth && c.quorumCommit != qcStale
		},
	},
	{
		name: "a live primary leading by its own WAL rule and committing writes is kept",
		holds: func(c leaderCase, problems []types.Problem) bool {
			ownRule := c.situation == sitLeads || c.situation == sitOwnChangePending
			healthy := c.observed && ownRule && c.postgres == pgPrimary && c.quorumCommit != qcStale &&
				(c.stepDown == stepDownNone || c.stepDown == stepDownRequestedEarlierTerm) && !c.tombstoned && !c.noLeader
			return !healthy || failoverProblem(problems) == nil
		},
	},
	{
		name: "failover is held for a promotion only for an observed leader under a fresh rule",
		holds: func(c leaderCase, problems []types.Problem) bool {
			return !hasCode(problems, types.ProblemLeaderPromotionInProgress) || (c.observed && c.ruleFresh)
		},
	},
	{
		name: "only a conclusive cause skips the fresh report before acting",
		holds: func(_ leaderCase, problems []types.Problem) bool {
			return !slices.ContainsFunc(problems, func(p types.Problem) bool {
				return p.SkipPreRecheckRefresh && !causeIsConclusive(p.Code)
			})
		},
	},
	{
		name: "a leader multiorch doesn't observe is never judged by its own postgres",
		holds: func(c leaderCase, problems []types.Problem) bool {
			return c.observed || !hasCode(problems, types.ProblemLeaderUnhealthy)
		},
	},
}

// cohortCutOff reports whether both followers are conclusively cut off from
// the leader (configured for it and not streaming, past the connect grace),
// which under the any-2-of-3 policy revokes its term.
func cohortCutOff(c leaderCase) bool {
	cutOff := func(f followerState) bool {
		return f == fsStaleKeepalive || f == fsNotStreaming || f == fsIneligible
	}
	return !c.ruleFresh && !c.requireAll && !c.noLeader && cutOff(c.followers[0]) && cutOff(c.followers[1])
}

// invariantRows is every row of the decision table, plus a leaving variant of
// each observed row.
func invariantRows() []decisionRow {
	rows := allDecisionRows()
	for _, r := range observedRows() {
		r.label = "leaving, " + r.label
		r.c.stepDown = stepDownIneligible
		rows = append(rows, r)
	}
	return rows
}

// TestLeaderDecisionInvariants checks every invariant against every row.
func TestLeaderDecisionInvariants(t *testing.T) {
	rows := invariantRows()
	decisions := make([][]types.Problem, len(rows))
	for i, r := range rows {
		decisions[i] = analyze(t, r.c)
	}
	for _, inv := range leaderInvariants {
		t.Run(inv.name, func(t *testing.T) {
			for i, r := range rows {
				violated := !inv.holds(r.c, decisions[i])
				known := inv.knownBug != nil && inv.knownBug(r.c)
				switch {
				case violated && !known:
					t.Errorf("violated: %s -> %s", r.label, renderDecision(decisions[i]))
				case known && !violated:
					t.Errorf("known bug fixed; narrow or remove knownBug: %s -> %s", r.label, renderDecision(decisions[i]))
				}
			}
		})
	}
}

// TestUnobservedLeaderJudgedByFollowers checks that, without a fresh report of
// the leader, its last report doesn't matter: only its followers decide.
func TestUnobservedLeaderJudgedByFollowers(t *testing.T) {
	// The situations in which the followers' rule names the leader, so they
	// stay the same while the leader's own report varies.
	situations := []situation{sitLeads, sitOwnChangePending, sitRePromoted, sitRecruitedByOther, sitNeverLearned}
	for _, r := range unobservedRows() {
		want := renderDecision(analyze(t, r.c))
		for _, sit := range situations {
			for _, pg := range allPostgresStates {
				c := r.c
				c.situation, c.postgres = sit, pg
				assert.Equal(t, want, renderDecision(analyze(t, c)), "%s with situation=%s pg=%s", r.label, sit, pg)
			}
		}
	}
}

// leaderAnalyzerSource is the file whose problem codes the table must cover.
const leaderAnalyzerSource = "leader_needs_replacement_analyzer.go"

// TestLeaderDecisionTableCoversEveryOutcome checks that the table shows every
// problem the analyzer can report, so adding an outcome means adding a row
// that produces it.
func TestLeaderDecisionTableCoversEveryOutcome(t *testing.T) {
	src, err := os.ReadFile(leaderAnalyzerSource)
	require.NoError(t, err)
	referenced := map[string]bool{}
	for _, m := range regexp.MustCompile(`types\.Problem([A-Z]\w*)`).FindAllStringSubmatch(string(src), -1) {
		if m[1] != "Code" { // the types.ProblemCode type
			referenced[m[1]] = true
		}
	}
	require.NotEmpty(t, referenced)

	produced := map[string]bool{}
	for _, r := range allDecisionRows() {
		for _, p := range analyze(t, r.c) {
			produced[string(p.Code)] = true
		}
	}
	for code := range referenced {
		assert.True(t, produced[code], "%s reports %s, but no row of the decision table produces it; add one", leaderAnalyzerSource, code)
	}
}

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
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
	"github.com/multigres/multigres/go/tools/testgolden"
)

// The decision table records the leader-replacement analyzer's decision for
// the leader states a pooler can report, in testdata/leader_decisions.golden,
// so a change in behavior shows up as a diff of readable lines. The states are
// defined in leader_decision_cases_test.go.

// decisionRow is a case and how the golden file labels it.
type decisionRow struct {
	label string
	c     leaderCase
}

// observedRows covers a leader multiorch observes, with healthy followers:
// every situation, postgres state and rule age. A Promote runs only where the
// pooler was told to lead, so its states appear only in those situations.
func observedRows() []decisionRow {
	var rows []decisionRow
	for _, sit := range allSituations {
		for _, pg := range allPostgresStates {
			if pg.promoteRunning() && !sit.toldToLead() {
				continue
			}
			for _, fresh := range []bool{true, false} {
				c := healthyLeader()
				c.situation, c.postgres, c.ruleFresh = sit, pg, fresh
				rows = append(rows, decisionRow{fmt.Sprintf("situation=%-18s pg=%-25s rule-fresh=%-5t", sit, pg, fresh), c})
			}
		}
	}
	return rows
}

// unobservedRows covers a leader multiorch doesn't observe, judged through its
// two followers: every pair of follower states, under a fresh and an old rule
// (a follower not yet streaming is given time under a fresh one).
func unobservedRows() []decisionRow {
	var rows []decisionRow
	for i, f1 := range allFollowerStates {
		for _, f2 := range allFollowerStates[i:] {
			for _, fresh := range []bool{true, false} {
				c := healthyLeader()
				c.observed, c.followers, c.ruleFresh = false, [2]followerState{f1, f2}, fresh
				rows = append(rows, decisionRow{fmt.Sprintf("followers=%-15s %-15s rule-fresh=%-5t", f1, f2, fresh), c})
			}
		}
	}
	return rows
}

// observedWithFollowerRows covers an observed leader in each postgres state
// with every pair of follower states, under an old rule, plus a promotion
// under a fresh one.
func observedWithFollowerRows() []decisionRow {
	var rows []decisionRow
	add := func(pg postgresState, fresh bool) {
		for i, f1 := range allFollowerStates {
			for _, f2 := range allFollowerStates[i:] {
				c := healthyLeader()
				c.postgres, c.ruleFresh, c.followers = pg, fresh, [2]followerState{f1, f2}
				if pg.promoteRunning() {
					c.situation = sitToldToTakeOver // a Promote runs only after one is told to lead
				}
				rows = append(rows, decisionRow{fmt.Sprintf("pg=%-25s rule-fresh=%-5t followers=%-15s %-15s", pg, fresh, f1, f2), c})
			}
		}
	}
	for _, pg := range allPostgresStates {
		add(pg, false)
	}
	add(pgPromoting, true)
	return rows
}

// quorumCommitRows covers the check that a leader that looks healthy, whether
// observed or vouched for by streaming followers, is still committing writes.
func quorumCommitRows() []decisionRow {
	var rows []decisionRow
	for _, observed := range []bool{true, false} {
		for _, qc := range allQuorumCommits {
			for _, decided := range []bool{true, false} {
				for _, arriving := range []bool{true, false} {
					c := healthyLeader()
					c.observed, c.quorumCommit, c.walArriving = observed, qc, arriving
					if !decided {
						c.situation = sitOwnChangePending
					}
					rows = append(rows, decisionRow{
						fmt.Sprintf("observed=%-5t quorum-commit=%-6s rule-decided=%-5t wal-arriving=%-5t", observed, qc, decided, arriving), c,
					})
				}
			}
		}
	}
	return rows
}

// specialRows covers leaders that step down or are gone, a shard with no
// leader, and a stricter durability policy.
func specialRows() []decisionRow {
	with := func(edit func(*leaderCase)) leaderCase {
		c := healthyLeader()
		edit(&c)
		return c
	}
	return []decisionRow{
		{"leaving (cohort-ineligible), leading a primary", with(func(c *leaderCase) { c.stepDown = stepDownIneligible })},
		{"leaving (cohort-ineligible), while promoting", with(func(c *leaderCase) {
			c.stepDown, c.situation, c.postgres, c.ruleFresh = stepDownIneligible, sitToldToTakeOver, pgPromoting, true
		})},
		{"leaving (cohort-ineligible), not observed", with(func(c *leaderCase) { c.stepDown, c.observed = stepDownIneligible, false })},
		{"requests demotion for its current term", with(func(c *leaderCase) { c.stepDown = stepDownRequested })},
		{"requests demotion for an earlier term", with(func(c *leaderCase) { c.stepDown = stepDownRequestedEarlierTerm })},
		{"prefers not to lead, leading a primary", with(func(c *leaderCase) { c.prefersNot = true })},
		{"shut down (tombstoned), not observed", with(func(c *leaderCase) { c.tombstoned, c.observed = true, false })},
		{"the shard's rule names no leader", with(func(c *leaderCase) { c.noLeader = true })},
		{"static leader, postgres a standby", with(func(c *leaderCase) { c.static, c.postgres = true, pgStandby })},
		{"postgres down, no follower recruitable", with(func(c *leaderCase) {
			c.postgres, c.followers = pgDown, [2]followerState{fsNotSeen, fsNotSeen}
		})},
		{"all three must ack, one follower streaming, not observed", with(func(c *leaderCase) {
			c.requireAll, c.observed, c.followers = true, false, [2]followerState{fsStreaming, fsNotSeen}
		})},
		{"all three must ack, one follower cut off, not observed", with(func(c *leaderCase) {
			c.requireAll, c.observed, c.followers = true, false, [2]followerState{fsStreaming, fsNotStreaming}
		})},
	}
}

type decisionSection struct {
	title string
	rows  []decisionRow
}

// decisionSections is the golden file's sections, in order.
func decisionSections() []decisionSection {
	return []decisionSection{
		{"An observed leader with healthy followers: decided by its own report", observedRows()},
		{"A leader multiorch doesn't observe: decided through its followers", unobservedRows()},
		{"An observed leader with each pair of follower states", observedWithFollowerRows()},
		{"A leader that looks healthy: is it still committing writes?", quorumCommitRows()},
		{"Special cases", specialRows()},
	}
}

// allDecisionRows is every row of the golden file.
func allDecisionRows() []decisionRow {
	var rows []decisionRow
	for _, s := range decisionSections() {
		rows = append(rows, s.rows...)
	}
	return rows
}

// analyze runs the leader-replacement analyzer on c.
func analyze(t *testing.T, c leaderCase) []types.Problem {
	t.Helper()
	sa := buildLeaderCase(c)
	problems, err := (&LeaderNeedsReplacementAnalyzer{factory: newTestActionFactory()}).Analyze(sa)
	require.NoError(t, err, "%+v", c)
	for i := range problems {
		problems[i].Description = strings.ReplaceAll(problems[i].Description, sa.ShardRef.String(), "<shard>")
	}
	return problems
}

// renderDecision renders problems as the golden file's right-hand side.
func renderDecision(problems []types.Problem) string {
	if len(problems) == 0 {
		return "keep"
	}
	var out []string
	for _, p := range problems {
		verdict := "keep, alert"
		if p.Code.IsFailoverProblem() {
			verdict = "replace"
		}
		out = append(out, fmt.Sprintf("%s %s (refresh=%t): %s", verdict, p.Code, !p.SkipPreRecheckRefresh, p.Description))
	}
	return strings.Join(out, " | ")
}

// decisionTableHeader explains the golden file to someone reading it cold.
const decisionTableHeader = `# The leader-replacement analyzer's decision for the leader states a pooler
# can report, written by TestLeaderDecisionTable (leader_decision_cases_test.go
# defines each state). Regenerate with:
#   UPDATE_GOLDEN=1 go test ./go/services/multiorch/recovery/analysis -run TestLeaderDecisionTable
# A diff here is a change in behavior (or wording); review each line.
# Each decision is "keep", "keep, alert <problem>" or "replace <problem>";
# refresh says whether the problem is re-checked with a fresh report before
# acting. Unless a row says otherwise, the leader leads by its own rule as a
# healthy primary, both followers stream from it, and the policy needs any 2
# of the 3 members.
`

// TestLeaderDecisionTable records the analyzer's decision for every row in
// testdata/leader_decisions.golden. A change that changes any decision shows
// up as a diff there; review it, then regenerate with UPDATE_GOLDEN=1.
func TestLeaderDecisionTable(t *testing.T) {
	var b strings.Builder
	b.WriteString(decisionTableHeader)
	for _, s := range decisionSections() {
		fmt.Fprintf(&b, "\n## %s\n", s.title)
		for _, r := range s.rows {
			fmt.Fprintf(&b, "%s -> %s\n", r.label, renderDecision(analyze(t, r.c)))
		}
	}
	testgolden.Check(t, filepath.Join("testdata", "leader_decisions.golden"), []byte(b.String()))
}

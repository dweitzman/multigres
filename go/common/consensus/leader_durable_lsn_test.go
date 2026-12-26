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

func TestLeaderDurableLSN(t *testing.T) {
	z1, z2 := poolerIDs.zone1, poolerIDs.zone2
	a, b, c, d := z1.a, z1.b, z1.c, z1.d

	// Rules name their first cohort member as leader.
	rule5 := makeRule(ruleNum(5, 0), atLeast(2), a, b, c)
	decided := func(rule *clustermetadatapb.ShardRule) *clustermetadatapb.RulePosition {
		return &clustermetadatapb.RulePosition{Decision: rule}
	}
	proposed := func(decision, proposal *clustermetadatapb.ShardRule) *clustermetadatapb.RulePosition {
		return &clustermetadatapb.RulePosition{Decision: decision, Proposal: proposal}
	}
	at := func(id *clustermetadatapb.ID, position *clustermetadatapb.RulePosition, lsn string) *clustermetadatapb.ConsensusStatus {
		return makeStatusWithProposal(id, position, nil, lsn)
	}
	promised := func(term int64, outgoing *clustermetadatapb.ShardRule, cs *clustermetadatapb.ConsensusStatus) *clustermetadatapb.ConsensusStatus {
		cs.TermRevocation = revocation(term, outgoing.GetRuleNumber())
		return cs
	}
	told := func(rule *clustermetadatapb.ShardRule, cs *clustermetadatapb.ConsensusStatus) *clustermetadatapb.ConsensusStatus {
		cs.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: decided(rule)}
		return cs
	}
	type statuses = []*clustermetadatapb.ConsensusStatus

	oneOfTwo := "is shown to be durable: durability not satisfied: 1 poolers, required 2"
	for _, tt := range []struct {
		name    string
		leader  *clustermetadatapb.ConsensusStatus
		others  statuses
		want    string // the durable LSN
		wantErr string
	}{
		// Which copies count.
		{
			name:   "a quorum holds the leader's WAL",
			leader: at(a, decided(rule5), "0/500"),
			others: statuses{at(b, decided(rule5), "0/500")},
			want:   "0/500",
		},
		{
			name:    "the leader's own copy is one of the quorum, not all of it",
			leader:  at(a, decided(rule5), "0/500"),
			wantErr: "no WAL under rule 5.0 " + oneOfTwo,
		},
		{
			name:   "a leader ahead of its followers is durable up to what they hold",
			leader: at(a, decided(rule5), "0/500"),
			others: statuses{at(b, decided(rule5), "0/4FF")},
			want:   "0/4FF",
		},
		{
			name:   "the best follower decides, in any order",
			leader: at(a, decided(rule5), "0/500"),
			others: statuses{at(b, decided(rule5), "0/200"), at(c, decided(rule5), "0/300")},
			want:   "0/300",
		},
		{
			name:   "a larger quorum is durable up to its slowest member",
			leader: at(a, decided(makeRule(ruleNum(5, 0), atLeast(3), a, b, c, d)), "0/500"),
			others: statuses{at(b, decided(rule5), "0/300"), at(c, decided(rule5), "0/200"), at(d, decided(rule5), "0/400")},
			want:   "0/300",
		},
		{
			// The leader may have changed its rule since, and with it the policy.
			name:   "WAL past the leader's status is not claimed",
			leader: at(a, decided(rule5), "0/500"),
			others: statuses{at(b, decided(rule5), "0/600"), at(c, decided(rule5), "0/700")},
			want:   "0/500",
		},
		{
			name:    "a pooler outside the cohort does not count",
			leader:  at(a, decided(rule5), "0/500"),
			others:  statuses{at(d, decided(rule5), "0/500")},
			wantErr: oneOfTwo,
		},
		{
			name:    "two statuses of one pooler count once",
			leader:  at(a, decided(rule5), "0/500"),
			others:  statuses{at(a, decided(rule5), "0/600")},
			wantErr: oneOfTwo,
		},
		{
			name:    "a status without a readable LSN does not count",
			leader:  at(a, decided(rule5), "0/500"),
			others:  statuses{at(b, decided(rule5), "")},
			wantErr: oneOfTwo,
		},

		// Other terms.
		{
			name:    "WAL that ends in an earlier term is on another history, however long",
			leader:  at(a, decided(rule5), "0/500"),
			others:  statuses{at(b, decided(makeRule(ruleNum(4, 0), atLeast(2), c, a, b)), "0/900")},
			wantErr: oneOfTwo,
		},
		{
			// b follows the leader of term 6 without having promised it anything.
			name:    "WAL that ends in a later term is on another history",
			leader:  at(a, decided(rule5), "0/500"),
			others:  statuses{at(b, proposed(rule5, makeRule(ruleNum(6, 0), atLeast(2), c, a, b)), "0/900")},
			wantErr: oneOfTwo,
		},
		{
			// b's copy may have come from the leader of term 6 before that leader wrote
			// its rule. A quorum holds the WAL, but a still later takeover may drop it.
			name:    "a copy that may have been stored after promising a later term does not count",
			leader:  at(a, decided(rule5), "0/500"),
			others:  statuses{promised(6, rule5, at(b, decided(rule5), "0/500"))},
			wantErr: oneOfTwo,
		},
		{
			name:   "a promise to the leader's own term does not disqualify a copy",
			leader: promised(5, makeRule(ruleNum(4, 0), atLeast(2), b, a, c), at(a, decided(rule5), "0/500")),
			others: statuses{promised(5, makeRule(ruleNum(4, 0), atLeast(2), b, a, c), at(b, decided(rule5), "0/500"))},
			want:   "0/500",
		},
		{
			// The recruitment for term 6 was abandoned. The leader then decided a later
			// rule than the one it would have replaced, so it can no longer succeed.
			name:   "a promise made moot by a later decision does not disqualify a copy",
			leader: at(a, decided(makeRule(ruleNum(5, 1), atLeast(2), a, b, c)), "0/500"),
			others: statuses{promised(6, rule5, at(b, decided(makeRule(ruleNum(5, 1), atLeast(2), a, b, c)), "0/500"))},
			want:   "0/500",
		},

		// Rule changes by the leader.
		{
			name:   "a follower that has not replayed the leader's latest rule still counts",
			leader: at(a, decided(makeRule(ruleNum(5, 1), atLeast(2), a, b, c)), "0/500"),
			others: statuses{at(b, decided(rule5), "0/500")},
			want:   "0/500",
		},
		{
			name:    "while a rule change is undecided, the old cohort alone is not enough",
			leader:  at(a, proposed(rule5, makeRule(ruleNum(5, 1), atLeast(2), a, b)), "0/500"),
			others:  statuses{at(c, decided(rule5), "0/500")},
			wantErr: "no WAL under rule 5.0 proposal=5.1 " + oneOfTwo,
		},
		{
			name:    "while a rule change is undecided, the new cohort alone is not enough",
			leader:  at(a, proposed(rule5, makeRule(ruleNum(5, 1), atLeast(2), a, b, c, d)), "0/500"),
			others:  statuses{at(d, decided(rule5), "0/500")},
			wantErr: oneOfTwo,
		},
		{
			name:   "while a rule change is undecided, a quorum of both rules is enough",
			leader: at(a, proposed(rule5, makeRule(ruleNum(5, 1), atLeast(2), a, b)), "0/500"),
			others: statuses{at(b, decided(rule5), "0/500")},
			want:   "0/500",
		},
		{
			// The leader has since decided 5.1 without b and c, and d has followed it.
			name:    "a status is judged by the cohort it names",
			leader:  at(a, decided(rule5), "0/500"),
			others:  statuses{at(d, decided(makeRule(ruleNum(5, 1), atLeast(2), a, d)), "0/600")},
			wantErr: "no WAL under rule 5.0 " + oneOfTwo,
		},
		{
			// The answer covers WAL that the leader wrote under 5.0.
			name:   "the new cohort proves WAL from before the rule change",
			leader: at(a, decided(makeRule(ruleNum(5, 1), atLeast(2), a, d)), "0/600"),
			others: statuses{at(d, decided(rule5), "0/400")},
			want:   "0/400",
		},
		{
			name:    "an undecided change with no policy satisfying both rules proves nothing",
			leader:  at(a, proposed(rule5, makeRule(ruleNum(5, 1), atLeast(3), a, b, c, d)), "0/500"),
			others:  statuses{at(b, decided(rule5), "0/500"), at(c, decided(rule5), "0/500")},
			wantErr: "cannot tell which policy the leader's writes must satisfy: ",
		},

		// Takeovers.
		{
			// b has written its rule and c has it, though nobody has marked it decided.
			name:   "a takeover's rule and WAL are durable once a quorum stores them",
			leader: promised(6, rule5, at(b, proposed(rule5, makeRule(ruleNum(6, 0), atLeast(2), b, a, c)), "0/500")),
			others: statuses{promised(6, rule5, at(c, proposed(rule5, makeRule(ruleNum(6, 0), atLeast(2), b, a, c)), "0/500"))},
			want:   "0/500",
		},
		{
			// a and b hold the WAL, but a's own next entries belong to term 6, whose rule
			// it has not written yet.
			name:    "a leader re-elected for a later term proves nothing until it writes that rule",
			leader:  promised(6, rule5, at(a, decided(rule5), "0/500")),
			others:  statuses{at(b, decided(rule5), "0/500"), at(c, decided(rule5), "0/500")},
			wantErr: "the leader of rule 5.0 has promised a later term",
		},
		{
			// The deposed leader has not heard of term 6. b and c hold the WAL too, and
			// b's promise hides when it stored it, but c's copy is enough.
			name:   "a deposed leader's WAL can still be proven durable",
			leader: at(a, decided(rule5), "0/500"),
			others: statuses{promised(6, rule5, at(b, decided(rule5), "0/500")), at(c, decided(rule5), "0/500")},
			want:   "0/500",
		},

		{
			// b took over without a's last WAL, and b and c have since decided rule 6 at a
			// higher LSN. The leader's WAL is older than that durable position by term and by
			// LSN, and yet it is lost: it is on a branch that b's history left behind.
			name:   "WAL older than a durable position is not durable if it is on another branch",
			leader: at(a, decided(rule5), "0/500"),
			others: statuses{
				promised(6, rule5, at(b, decided(makeRule(ruleNum(6, 0), atLeast(2), b, a, c)), "0/900")),
				promised(6, rule5, at(c, decided(makeRule(ruleNum(6, 0), atLeast(2), b, a, c)), "0/900")),
			},
			wantErr: "no WAL under rule 5.0 " + oneOfTwo,
		},

		// Policies.
		{
			name:   "one required pooler: the leader's own copy is enough",
			leader: at(a, decided(makeRule(ruleNum(5, 0), atLeast(1), a, b, c)), "0/500"),
			want:   "0/500",
		},
		{
			name:    "multi-cell: a quorum within one cell is not enough",
			leader:  at(a, decided(makeRule(ruleNum(5, 0), multiCell(2), a, b, z2.c)), "0/500"),
			others:  statuses{at(b, decided(makeRule(ruleNum(5, 0), multiCell(2), a, b, z2.c)), "0/500")},
			wantErr: "is shown to be durable: durability not satisfied: poolers span 1 cells, required 2",
		},
		{
			name:   "multi-cell: a copy in a second cell is enough",
			leader: at(a, decided(makeRule(ruleNum(5, 0), multiCell(2), a, b, z2.c)), "0/500"),
			others: statuses{at(z2.c, decided(makeRule(ruleNum(5, 0), multiCell(2), a, b, z2.c)), "0/500")},
			want:   "0/500",
		},

		{
			// a proposed 5.1, which one pooler can satisfy, and wrote on. A takeover that
			// a has not heard of decided 5.1 without a's later WAL, and d follows it. By
			// d's report a's own copy would be enough, but a is still held to rule 5.0.
			name:    "a rule decided by a takeover does not loosen the leader's policy",
			leader:  at(a, proposed(rule5, makeRule(ruleNum(5, 1), atLeast(1), a, b, c)), "0/900"),
			others:  statuses{at(d, decided(makeRule(ruleNum(5, 1), atLeast(1), a, b, c)), "0/600")},
			wantErr: "no WAL under rule 5.0 proposal=5.1 " + oneOfTwo,
		},

		// Only a leader's own status will do.
		{
			name:    "a standby with the latest rule",
			leader:  at(b, decided(rule5), "0/500"),
			others:  statuses{at(a, decided(rule5), "0/500"), at(c, decided(rule5), "0/500")},
			wantErr: "the pooler does not lead its rule 5.0",
		},
		{
			// a led term 5 and now follows b.
			name:    "a former leader that has replayed the later rule",
			leader:  at(a, decided(makeRule(ruleNum(6, 0), atLeast(2), b, a, c)), "0/900"),
			others:  statuses{at(b, decided(makeRule(ruleNum(6, 0), atLeast(2), b, a, c)), "0/900")},
			wantErr: "the pooler does not lead its rule 6.0",
		},
		{
			// a has received WAL from b, the leader of term 6, but not replayed b's rule.
			name:    "a former leader that was told to follow another",
			leader:  told(makeRule(ruleNum(6, 0), atLeast(2), b, a, c), at(a, decided(rule5), "0/900")),
			others:  statuses{at(c, decided(rule5), "0/900")},
			wantErr: "the leader of rule 5.0 knows of the later rule 6.0",
		},
		{
			name:   "a leader told of its own later rule in the same term",
			leader: told(makeRule(ruleNum(5, 1), atLeast(2), a, b, c), at(a, decided(rule5), "0/500")),
			others: statuses{at(b, decided(rule5), "0/500")},
			want:   "0/500",
		},
		{
			name:    "a leader's status with no rule",
			leader:  at(a, nil, "0/500"),
			wantErr: "the pooler does not lead its rule none",
		},
		{
			name:    "a leader's status without a readable LSN",
			leader:  at(a, decided(rule5), ""),
			others:  statuses{at(b, decided(rule5), "0/500")},
			wantErr: "the leader reports no readable WAL position",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := LeaderDurableLSN(tt.leader, tt.others)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.String())
		})
	}
}

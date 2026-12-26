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
	"cmp"
	"fmt"
	"slices"

	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// LeaderDurableLSN returns the LSN up to which the statuses prove the leader's WAL
// durable: every later leader will hold it. It is never past the LSN leader reports.
//
// The answer is about WAL of the leader's current term, whichever of its rules wrote
// it: a term has one leader and one history. It says nothing about a position from
// another term, however low its LSN, since a takeover may have left that WAL behind.
//
// WAL is durable once poolers that satisfy the leader's write policy have stored it
// in the leader's term (see storedInTerm). Any recruitment large enough to revoke
// the leader's rule then includes one of them, and a recruit can lead only if it
// holds all the WAL any recruit does (see eligibleLeaders). They need not have stored
// it at the same time, and nobody need have noticed, so the statuses can be of
// different ages, and WAL that was once durable stays durable.
//
// More WAL may be durable than is shown here. A pooler with no status counts as
// holding nothing, and if too few hold anything the result is an error. A failover
// asks the opposite question, what might be durable, and must assume that a pooler
// it did not recruit holds everything (see proposalMayBeDecided).
//
// leader is a status reported by a pooler that leads its latest rule; anything else is
// an error (see checkLeads). others are statuses of other poolers, from any time.
//
// The proof relies on rules being revoked by recruitment. It does not cover a rule
// revoked by an external cert (see proveRevokedByCert).
func LeaderDurableLSN(leader *clustermetadatapb.ConsensusStatus, others []*clustermetadatapb.ConsensusStatus) (pgutil.LSN, error) {
	transition := NewRuleTransition(leader.GetCurrentPosition().GetPosition())
	if err := checkLeads(leader, transition); err != nil {
		return 0, err
	}
	leaderLSN, err := pgutil.ParseLSN(leader.GetCurrentPosition().GetLsn())
	if err != nil {
		return 0, mterrors.Wrap(err, "the leader reports no readable WAL position")
	}
	policy, err := transition.WritePolicy()
	if err != nil {
		return 0, mterrors.Wrap(err, "cannot tell which policy the leader's writes must satisfy")
	}

	type copyOfWAL struct {
		holder *clustermetadatapb.ID
		lsn    pgutil.LSN
	}
	copies := []copyOfWAL{{leader.GetId(), leaderLSN}}
	term := transition.PossiblyUndecidedRule().GetRuleNumber().GetCoordinatorTerm()
	for _, cs := range others {
		if lsn, ok := storedInTerm(cs, term); ok {
			// WAL past the leader's status may have been written under a rule that the
			// status does not show, and so under another policy.
			copies = append(copies, copyOfWAL{cs.GetId(), min(lsn, leaderLSN)})
		}
	}
	// Going down from the longest copy, the first LSN at which the holders so far
	// satisfy the policy is the highest one that a quorum holds.
	slices.SortFunc(copies, func(a, b copyOfWAL) int { return cmp.Compare(b.lsn, a.lsn) })
	var holders []*clustermetadatapb.ID
	for _, c := range copies {
		holders = append(holders, c.holder)
		if err = policy.Policy.SatisfiedBy(intersectStandbys(policy.Cohort, holders)); err == nil {
			return c.lsn, nil
		}
	}
	return 0, fmt.Errorf("no WAL under rule %s is shown to be durable: %w", transition, err)
}

// checkLeads returns an error unless cs, which reports transition, is the status of the
// leader of its latest rule and its WAL belongs to that rule's term.
//
// WAL stays durable after its leader is deposed, so this is not about whether the pooler
// still leads. It is about the term: WAL from a later term is reported under the old rule
// until the later rule is replayed or written.
func checkLeads(cs *clustermetadatapb.ConsensusStatus, transition RuleTransition) error {
	rule := transition.PossiblyUndecidedRule()
	if !RuleNamesLeader(rule, cs.GetId()) {
		return fmt.Errorf("the pooler does not lead its rule %s", transition)
	}
	// Its newest WAL may be from the later term, even if it was chosen to lead that term
	// too: what it writes before its new rule is still reported under the old one.
	if transition.IsRevokedBy(cs.GetTermRevocation()) {
		return fmt.Errorf("the leader of rule %s has promised a later term", transition)
	}
	// The same, for a leader told to follow another, which takes no promise. This is kept
	// in memory, so a pooler that has restarted since does not report it.
	told := PossiblyUndecidedRule(cs.GetReplicationPrimary().GetPosition()).GetRuleNumber()
	if told.GetCoordinatorTerm() > rule.GetRuleNumber().GetCoordinatorTerm() {
		return fmt.Errorf("the leader of rule %s knows of the later rule %s", transition, FormatRuleNumber(told))
	}
	return nil
}

// storedInTerm returns the LSN up to which cs shows that its pooler stored the WAL of
// term's leader while no later term had fenced it off, and false if it shows none.
func storedInTerm(cs *clustermetadatapb.ConsensusStatus, term int64) (pgutil.LSN, bool) {
	position := NewRuleTransition(cs.GetCurrentPosition().GetPosition())
	// WAL received after promising a later term may come from that term's leader, and
	// the recruitment that took the promise does not count it for this term.
	if position.IsRevokedBy(cs.GetTermRevocation()) {
		return 0, false
	}
	// Each term has one leader, so WAL that ends in the term follows that leader's
	// history. LSNs of different terms say nothing about each other.
	if position.PossiblyUndecidedRule().GetRuleNumber().GetCoordinatorTerm() != term {
		return 0, false
	}
	lsn, err := pgutil.ParseLSN(cs.GetCurrentPosition().GetLsn())
	return lsn, err == nil
}

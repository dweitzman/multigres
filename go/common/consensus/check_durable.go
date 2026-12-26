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
	"fmt"

	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// CheckDurable returns nil if statuses prove that a leader's WAL is durable up to
// target: every later leader will hold it.
//
// WAL is durable once poolers that satisfy the leader's write policy have stored it
// in the leader's term (see storedInTerm). Any recruitment large enough to revoke
// the leader's rule then includes one of them, and a recruit can lead only if it
// holds all the WAL any recruit does (see eligibleLeaders). They need not have stored
// it at the same time, and nobody need have noticed, so the statuses can be of
// different ages, and WAL that was once durable stays durable.
//
// An error means durability was not shown, not that the WAL is not durable. A
// pooler with no status counts as holding nothing. A failover asks the opposite
// question, what might be durable, and must assume that a pooler it did not
// recruit holds everything (see proposalMayBeDecided).
//
// target is a position that the leader its latest rule names has reported about
// itself. Being older than a durable position does not make it durable: a takeover
// may have left behind the last WAL of the leader it replaced. So target is judged
// only by poolers in its own term:
//   - A target from an earlier rule of the leader's current term is accepted. A term
//     has one leader and one history, so its later rules extend that WAL.
//   - A target from an earlier term is an error if its leader has moved on to a later
//     one. If its leader has not, poolers in later terms don't count.
//
// A standby's position won't do, even one with the latest rule, and this function
// cannot detect it: a position does not say which pooler reported it. A standby's
// rule is read from replayed WAL and its LSN from received WAL, so the LSN can lie
// beyond a rule change that the rule does not show.
//
// statuses must include one from that leader, read no earlier than target. Only the
// leader knows which policy its writes must satisfy: it may have changed the rule
// since target, and a follower can report a rule as decided that was decided by a
// later takeover, not by this leader.
//
// The proof relies on rules being revoked by recruitment. It does not cover a rule
// revoked by an external cert (see proveRevokedByCert).
func CheckDurable(target *clustermetadatapb.PoolerPosition, statuses []*clustermetadatapb.ConsensusStatus) error {
	targetRule := PossiblyUndecidedRule(target.GetPosition())
	term := targetRule.GetRuleNumber().GetCoordinatorTerm()
	lsn, err := pgutil.ParseLSN(target.GetLsn())
	if err != nil {
		return mterrors.Wrap(err, "invalid target position")
	}
	transition, err := leaderTransition(targetRule, statuses)
	if err != nil {
		return err
	}
	policy, err := transition.WritePolicy()
	if err != nil {
		return mterrors.Wrap(err, "cannot tell which policy the leader's writes must satisfy")
	}

	var holders []*clustermetadatapb.ConsensusStatus
	for _, cs := range statuses {
		if storedInTerm(cs, term, lsn) {
			holders = append(holders, cs)
		}
	}
	if err := policy.Policy.SatisfiedBy(statusesToIDs(filterCohortStatuses(policy.Cohort, holders))); err != nil {
		return fmt.Errorf("WAL up to %s under rule %s is not shown to be durable: %w", lsn, transition, err)
	}
	return nil
}

// leaderTransition returns the rules that the leader of rule reports, provided that it
// still leads the term of rule.
func leaderTransition(rule *clustermetadatapb.ShardRule, statuses []*clustermetadatapb.ConsensusStatus) (RuleTransition, error) {
	for _, cs := range statuses {
		if !RuleNamesLeader(rule, cs.GetId()) {
			continue
		}
		current := NewRuleTransition(cs.GetCurrentPosition().GetPosition())
		// Even a leader chosen again for the later term is refused: until it writes its
		// new rule it reports the old term, but what it writes belongs to the new one.
		if current.IsRevokedBy(cs.GetTermRevocation()) {
			return RuleTransition{}, fmt.Errorf("the leader of rule %s has promised a later term", FormatRuleNumber(rule.GetRuleNumber()))
		}
		latest := current.PossiblyUndecidedRule().GetRuleNumber()
		if latest.GetCoordinatorTerm() != rule.GetRuleNumber().GetCoordinatorTerm() || CompareRuleNumbers(latest, rule.GetRuleNumber()) < 0 {
			return RuleTransition{}, fmt.Errorf("the leader of rule %s reports rule %s, from another term or an older status",
				FormatRuleNumber(rule.GetRuleNumber()), current)
		}
		return current, nil
	}
	return RuleTransition{}, fmt.Errorf("no status from the leader of rule %s", FormatRuleNumber(rule.GetRuleNumber()))
}

// storedInTerm reports whether cs shows that its pooler stored the WAL of term's
// leader up to lsn while no later term had fenced it off.
func storedInTerm(cs *clustermetadatapb.ConsensusStatus, term int64, lsn pgutil.LSN) bool {
	position := NewRuleTransition(cs.GetCurrentPosition().GetPosition())
	// WAL received after promising a later term may come from that term's leader, and
	// the recruitment that took the promise does not count it for this term.
	if position.IsRevokedBy(cs.GetTermRevocation()) {
		return false
	}
	// Each term has one leader, so WAL that ends in the term follows that leader's
	// history. LSNs of different terms say nothing about each other.
	if position.PossiblyUndecidedRule().GetRuleNumber().GetCoordinatorTerm() != term {
		return false
	}
	stored, err := pgutil.ParseLSN(cs.GetCurrentPosition().GetLsn())
	return err == nil && stored >= lsn
}

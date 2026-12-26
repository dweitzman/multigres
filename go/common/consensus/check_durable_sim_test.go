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
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// TestCheckDurable_NeverContradictedByALaterLeader runs shards through random
// writes, rule changes, takeovers, abandoned recruitments and rewinds, and asks
// CheckDurable about statuses read along the way. WAL it calls durable must be held
// by every leader of a later term, whether that leader is appointed before or after
// the answer.
//
// Promises, recruitment and proposals go through this package's own functions; only
// PostgreSQL and the poolers are simulated.
func TestCheckDurable_NeverContradictedByALaterLeader(t *testing.T) {
	const shards = 2000

	proven, afterTakeover := 0, 0
	for seed := range int64(shards) {
		s := newSimShard(seed)
		s.run()
		if s.contradiction != "" {
			t.Fatalf("seed %d: %s\n%s", seed, s.contradiction, strings.Join(s.trace, "\n"))
		}
		proven += len(s.proven)
		if len(s.appointed) > 0 {
			afterTakeover++
		}
	}
	// Guard against a simulation that never reaches the interesting states.
	assert.Greater(t, proven, shards)
	assert.Greater(t, afterTakeover, shards/2)

	// The simulation must be able to catch a wrong answer: hiding the promises makes
	// CheckDurable count copies that a later term does not.
	t.Run("statuses that hide promises are contradicted", func(t *testing.T) {
		for seed := range int64(shards) {
			s := newSimShard(seed)
			s.hidePromises = true
			if s.run(); s.contradiction != "" {
				return
			}
		}
		t.Fatal("no contradiction found")
	})
}

// simEntry is one WAL entry: a data write, or a rule being proposed or decided.
type simEntry struct {
	id      int
	rule    *clustermetadatapb.ShardRule // nil for data
	decided bool
}

// simPooler is a pooler and its PostgreSQL. An LSN is a number of WAL entries.
type simPooler struct {
	id       *clustermetadatapb.ID
	wal      []simEntry
	replayed int // how much of wal has been replayed
	promise  *clustermetadatapb.TermRevocation
	upstream *simPooler // nil when not streaming
	// known is the newest rule position the pooler was told to act on.
	known *clustermetadatapb.RulePosition
	// leads is whether it is acting as the leader under known.
	leads bool
	// floor is what a rewind may have dropped, which bars it from being recruited.
	floor *clustermetadatapb.PoolerPosition
}

// simStatus is a status with the WAL its pooler held when it was read.
type simStatus struct {
	status *clustermetadatapb.ConsensusStatus
	wal    []simEntry
}

// simHistory is WAL that belongs to a term: proven durable in it, or held by its
// leader when appointed.
type simHistory struct {
	term int64
	wal  []simEntry
}

type simShard struct {
	rand     *rand.Rand
	clock    int64
	poolers  []*simPooler
	observed map[*simPooler]simStatus

	proven        []simHistory
	appointed     []simHistory
	contradiction string
	trace         []string

	hidePromises bool
}

func newSimShard(seed int64) *simShard {
	s := &simShard{rand: rand.New(rand.NewPCG(uint64(seed), 0)), observed: map[*simPooler]simStatus{}}
	var ids []*clustermetadatapb.ID
	for i := range 3 + s.rand.IntN(3) {
		ids = append(ids, makeID(fmt.Sprintf("zone%d", 1+i%2), string(rune('a'+i))))
	}
	policy := multiCell(2)
	if s.rand.IntN(3) > 0 {
		policy = atLeast(int32(1 + s.rand.IntN(len(ids))))
	}
	rule := makeRule(ruleNum(1, 0), policy, ids...)
	for _, id := range ids {
		s.poolers = append(s.poolers, &simPooler{
			id: id, wal: []simEntry{{rule: rule, decided: true}}, replayed: 1,
			known: &clustermetadatapb.RulePosition{Decision: rule},
		})
	}
	s.poolers[0].leads = true
	for _, p := range s.poolers[1:] {
		p.upstream = s.poolers[0]
	}
	return s
}

func (s *simShard) run() {
	for step := 0; step < 200 && s.contradiction == ""; step++ {
		p := s.poolers[s.rand.IntN(len(s.poolers))]
		switch n := s.rand.IntN(100); {
		case n < 15:
			s.write(p)
		case n < 45:
			s.stream(p)
		case n < 55:
			p.replayed = len(p.wal)
		case n < 63:
			s.changeRule(p)
		case n < 75:
			s.advanceRule(p)
		case n < 78:
			s.takeOver()
		case n < 86:
			s.follow(p)
		default:
			s.observe(p)
			s.askDurable()
		}
	}
}

func (s *simShard) logf(format string, args ...any) {
	s.trace = append(s.trace, fmt.Sprintf(format, args...))
}

func (s *simShard) append(p *simPooler, rule *clustermetadatapb.ShardRule, decided bool) {
	s.clock++
	p.wal = append(p.wal[:len(p.wal):len(p.wal)], simEntry{id: int(s.clock), rule: rule, decided: decided})
	p.replayed = len(p.wal)
	s.logf("%s writes entry %d (rule %s, decided %t)", p.id.GetName(), len(p.wal), FormatRuleNumber(rule.GetRuleNumber()), decided)
}

func (s *simShard) write(p *simPooler) {
	if p.leads {
		s.append(p, nil, false)
	}
}

// stream copies WAL from p's upstream, rewinding p first if their WAL has diverged.
func (s *simShard) stream(p *simPooler) {
	if p.upstream == nil {
		return
	}
	source := p.upstream.wal
	if !simHolds(source, p.wal) {
		if held := simPosition(p.wal, len(p.wal)); p.floor == nil || CompareWALProgress(held, p.floor) > 0 {
			p.floor = held
		}
		shared := 0
		for shared < min(len(source), len(p.wal)) && source[shared].id == p.wal[shared].id {
			shared++
		}
		p.wal = p.wal[:shared]
		p.replayed = min(p.replayed, shared)
		s.logf("%s rewinds to entry %d", p.id.GetName(), shared)
	}
	if missing := len(source) - len(p.wal); missing > 0 {
		upTo := len(p.wal) + 1 + s.rand.IntN(missing)
		p.wal = source[:upTo:upTo]
		s.logf("%s receives up to entry %d from %s", p.id.GetName(), upTo, p.upstream.id.GetName())
	}
}

// changeRule has a leader propose a new cohort, a new required count, or no change.
func (s *simShard) changeRule(p *simPooler) {
	position := simPosition(p.wal, len(p.wal)).GetPosition()
	current := position.GetDecision()
	if !p.leads || !IsRuleDecided(position) || !RuleNamesLeader(current, p.id) ||
		CompareRuleNumbers(current.GetRuleNumber(), PossiblyUndecidedRule(p.known).GetRuleNumber()) < 0 {
		return
	}
	number := ruleNum(current.GetRuleNumber().GetCoordinatorTerm(), current.GetRuleNumber().GetLeaderSubterm()+1)
	next := s.changedRule(current, number, p.id)
	if _, err := NewRuleTransition(&clustermetadatapb.RulePosition{Decision: current, Proposal: next}).WritePolicy(); err != nil {
		return
	}
	s.append(p, next, false)
}

// changedRule is current with number and leader, and maybe another cohort or count.
func (s *simShard) changedRule(current *clustermetadatapb.ShardRule, number *clustermetadatapb.RuleNumber, leader *clustermetadatapb.ID) *clustermetadatapb.ShardRule {
	next := proto.Clone(current).(*clustermetadatapb.ShardRule)
	next.RuleNumber, next.LeaderId = number, leader
	if s.rand.IntN(2) == 0 {
		next.CohortMembers = []*clustermetadatapb.ID{leader}
		for _, p := range s.poolers {
			if !idsEqual(p.id, leader) && s.rand.IntN(3) > 0 {
				next.CohortMembers = append(next.CohortMembers, p.id)
			}
		}
	} else if next.GetDurabilityPolicy().GetQuorumType() == clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N && s.rand.IntN(2) == 0 {
		next.DurabilityPolicy = atLeast(int32(1 + s.rand.IntN(len(next.CohortMembers))))
	}
	if policy, err := NewPolicyFromProto(next.GetDurabilityPolicy()); err != nil || policy.SatisfiedBy(next.CohortMembers) != nil {
		next.CohortMembers, next.DurabilityPolicy = current.CohortMembers, current.DurabilityPolicy
	}
	return next
}

// advanceRule has a leader take the next step it can: decide the proposal in its
// WAL, or write the rule it was appointed under.
func (s *simShard) advanceRule(p *simPooler) {
	if !p.leads {
		return
	}
	position := simPosition(p.wal, len(p.wal)).GetPosition()
	if IsRuleDecided(position) {
		if appointed := PossiblyUndecidedRule(p.known); CompareRuleNumbers(appointed.GetRuleNumber(), position.GetDecision().GetRuleNumber()) > 0 {
			s.append(p, appointed, false)
		}
		return
	}
	// A takeover may change cohort and count at once, which has no policy
	// satisfying both rules. Its leader then can't decide.
	policy, err := NewRuleTransition(position).WritePolicy()
	if err != nil {
		return
	}
	proposed := len(p.wal)
	for p.wal[proposed-1].rule == nil {
		proposed--
	}
	acked := []*clustermetadatapb.ConsensusStatus{{Id: p.id}}
	for _, follower := range s.poolers {
		if follower.upstream == p && simHolds(follower.wal, p.wal[:proposed]) {
			acked = append(acked, &clustermetadatapb.ConsensusStatus{Id: follower.id})
		}
	}
	if policy.Policy.SatisfiedBy(statusesToIDs(filterCohortStatuses(policy.Cohort, acked))) == nil {
		s.append(p, position.GetProposal(), true)
	}
}

// takeOver recruits some poolers and appoints a leader if they allow it. If not, the
// recruitment is abandoned and its promises remain.
func (s *simShard) takeOver() {
	var seen []*clustermetadatapb.ConsensusStatus
	for _, p := range s.poolers {
		if s.rand.IntN(4) > 0 {
			seen = append(seen, p.status())
		}
	}
	if len(seen) == 0 {
		return
	}
	s.clock++
	coordinator := makeID("zone1", fmt.Sprintf("coordinator-%d", s.clock))
	revocation, err := NewTermRevocation(seen, coordinator, timestamppb.New(time.Unix(s.clock, 0)), 0)
	if err != nil {
		return
	}
	term := revocation.GetRevokedBelowTerm()

	var statuses []*clustermetadatapb.ConsensusStatus
	for _, p := range s.poolers {
		if s.rand.IntN(5) > 0 {
			replayed := p.replayed
			p.replayed = len(p.wal) // Recruit waits for replay before it reads the position
			if ValidateRevocation(p.status(), revocation) == nil {
				p.promise, p.leads, p.upstream = revocation, false, nil
				s.logf("%s is recruited for term %d", p.id.GetName(), term)
			} else {
				p.replayed = replayed
			}
		}
		statuses = append(statuses, p.status())
	}
	proposal, err := BuildSafeProposal(revocation, statuses, func(r RecruitmentResult) (*consensusdatapb.CoordinatorProposal, error) {
		leader := r.EligibleLeaders[s.rand.IntN(len(r.EligibleLeaders))].GetId()
		rule := proto.Clone(r.OutgoingRule).(*clustermetadatapb.ShardRule)
		rule.RuleNumber, rule.LeaderId = ruleNum(term, 0), leader
		if r.OutgoingRuleDecided {
			rule = s.changedRule(r.OutgoingRule, ruleNum(term, 0), leader)
		}
		return &consensusdatapb.CoordinatorProposal{
			TermRevocation:     revocation,
			ProposalLeader:     &clustermetadatapb.PoolerAddress{Id: leader},
			ProposedTransition: &clustermetadatapb.RulePosition{Decision: r.OutgoingRule, Proposal: rule},
		}, nil
	})
	if err != nil {
		return
	}
	for _, p := range s.poolers {
		if idsEqual(p.id, proposal.GetProposalLeader().GetId()) {
			p.leads, p.known = true, proposal.GetProposedTransition()
			s.logf("%s is appointed for term %d, holding %d entries", p.id.GetName(), term, len(p.wal))
			s.appointed = append(s.appointed, simHistory{term, p.wal})
		}
	}
	s.checkHistories()
}

// follow has p accept a random leader's rule the way SetPrimary does, which takes no
// promise.
func (s *simShard) follow(p *simPooler) {
	leader := s.poolers[s.rand.IntN(len(s.poolers))]
	if leader == p || !leader.leads {
		return
	}
	told := leader.known
	if written := simPosition(leader.wal, len(leader.wal)).GetPosition(); CompareAuthority(written, told) > 0 {
		told = written
	}
	if IsRuleRevoked(told, p.promise) || CompareAuthority(told, p.known) < 0 ||
		CompareAuthority(told, simPosition(p.wal, p.replayed).GetPosition()) < 0 {
		return
	}
	p.known, p.upstream, p.leads = told, leader, false
	s.logf("%s follows %s", p.id.GetName(), leader.id.GetName())
}

func (s *simShard) observe(p *simPooler) {
	status := p.status()
	if s.hidePromises {
		status.TermRevocation = nil
	}
	s.observed[p] = simStatus{status, p.wal}
	s.logf("%s reports %s@%s promise %d", p.id.GetName(), FormatRulePosition(status.GetCurrentPosition().GetPosition()),
		status.GetCurrentPosition().GetLsn(), status.GetTermRevocation().GetRevokedBelowTerm())
}

// askDurable asks about a random earlier position of every leader observed, with the
// latest status of a random set of the other poolers, however old.
func (s *simShard) askDurable() {
	for _, p := range s.poolers {
		leader, ok := s.observed[p]
		if !ok {
			continue
		}
		wal := leader.wal[:1+s.rand.IntN(len(leader.wal))]
		target := simPosition(wal, len(wal))
		rule := PossiblyUndecidedRule(target.GetPosition())
		if !RuleNamesLeader(rule, p.id) {
			continue
		}
		statuses := []*clustermetadatapb.ConsensusStatus{leader.status}
		for _, other := range s.poolers {
			if seen, ok := s.observed[other]; ok && other != p && s.rand.IntN(4) > 0 {
				statuses = append(statuses, seen.status)
			}
		}
		if CheckDurable(target, statuses) != nil {
			continue
		}
		s.logf("durable: the WAL of %s under %s up to entry %d", p.id.GetName(), FormatRuleNumber(rule.GetRuleNumber()), len(wal))
		s.proven = append(s.proven, simHistory{rule.GetRuleNumber().GetCoordinatorTerm(), wal})
	}
	s.checkHistories()
}

func (s *simShard) checkHistories() {
	for _, durable := range s.proven {
		for _, later := range s.appointed {
			if later.term > durable.term && !simHolds(later.wal, durable.wal) {
				s.contradiction = fmt.Sprintf("the leader of term %d lacks WAL proven durable in term %d", later.term, durable.term)
				return
			}
		}
	}
}

// status is what p reports: its rule from replayed WAL, its LSN from received WAL.
func (p *simPooler) status() *clustermetadatapb.ConsensusStatus {
	cs := &clustermetadatapb.ConsensusStatus{Id: p.id, CurrentPosition: simPosition(p.wal, p.replayed), TermRevocation: p.promise}
	if p.floor != nil && CompareWALProgress(cs.CurrentPosition, p.floor) < 0 {
		cs.RecruitBlockedUntil = LsnPositionOf(p.floor)
	}
	return cs
}

func simPosition(wal []simEntry, replayed int) *clustermetadatapb.PoolerPosition {
	position := &clustermetadatapb.RulePosition{}
	for _, e := range wal[:replayed] {
		switch {
		case e.rule == nil:
		case e.decided:
			position.Decision, position.Proposal = e.rule, nil
		default:
			position.Proposal = e.rule
		}
	}
	return &clustermetadatapb.PoolerPosition{Position: position, Lsn: pgutil.LSN(len(wal)).String()}
}

// simHolds reports whether wal starts with prefix. An entry's ID fixes all before it.
func simHolds(wal, prefix []simEntry) bool {
	return len(prefix) == 0 || (len(prefix) <= len(wal) && wal[len(prefix)-1].id == prefix[len(prefix)-1].id)
}

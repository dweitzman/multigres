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
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
)

// toldToLead reports whether, in s, the pooler was told by RPC a rule that makes
// it leader, as a Promote does before pg_promote. Only then can a Promote run.
func (s situation) toldToLead() bool {
	return s == sitToldToTakeOver || s == sitTakeoverProposed || s == sitRePromoted
}

// situation is where a leader stands in consensus: its WAL rule, a rule it was
// told by RPC, a recruit it accepted, and the shard's rule, set together as one
// consistent scenario.
type situation int

const (
	// It leads: its WAL holds the shard's decided rule naming it.
	sitLeads situation = iota
	// It leads, with its own rule change (e.g. adding a cohort member) proposed
	// in its WAL, waiting on follower acks.
	sitOwnChangePending
	// A failover onto it from another leader: recruited for term 6 and told
	// its rule by Promote, which hasn't written it to its WAL.
	sitToldToTakeOver
	// As sitToldToTakeOver, with the new rule proposed in its WAL.
	sitTakeoverProposed
	// It led term 5, was recruited for term 6, and told it leads again.
	sitRePromoted
	// It led term 5 and accepted another coordinator's recruit for term 6,
	// which hasn't named a new leader yet.
	sitRecruitedByOther
	// The shard's rule names it, but its WAL still names the previous leader
	// and nobody told it.
	sitNeverLearned
)

var allSituations = []situation{
	sitLeads, sitOwnChangePending, sitToldToTakeOver, sitTakeoverProposed,
	sitRePromoted, sitRecruitedByOther, sitNeverLearned,
}

func (s situation) String() string {
	switch s {
	case sitLeads:
		return "leads"
	case sitOwnChangePending:
		return "own-change-pending"
	case sitToldToTakeOver:
		return "told-to-take-over"
	case sitTakeoverProposed:
		return "takeover-proposed"
	case sitRePromoted:
		return "re-promoted"
	case sitRecruitedByOther:
		return "recruited-by-other"
	case sitNeverLearned:
		return "never-learned"
	}
	panic(fmt.Sprintf("unknown situation %d", int(s)))
}

// postgresState is what the leader reports about its postgres.
type postgresState int

const (
	pgPrimary postgresState = iota
	pgStandby
	// Promote is running, before pg_promote: postgres is still in recovery.
	pgPromoteBeforePgPromote
	// pg_promote is running.
	pgPromoting
	// Promote is running, after pg_promote, until postgres accepts connections:
	// postgres is a primary, and the rule isn't written yet.
	pgPromoteAfterPgPromote
	// Running but not answering pg_isready, briefly (within the anti-flap
	// window since it last answered).
	pgUnresponsiveBriefly
	// Running but not answering pg_isready for a long time.
	pgUnresponsive
	// Not running.
	pgDown
)

var allPostgresStates = []postgresState{
	pgPrimary, pgStandby, pgPromoteBeforePgPromote, pgPromoting, pgPromoteAfterPgPromote,
	pgUnresponsiveBriefly, pgUnresponsive, pgDown,
}

// promoteRunning reports whether p is a state of a running Promote.
func (p postgresState) promoteRunning() bool {
	return p == pgPromoteBeforePgPromote || p == pgPromoting || p == pgPromoteAfterPgPromote
}

func (p postgresState) String() string {
	switch p {
	case pgPrimary:
		return "primary"
	case pgStandby:
		return "standby"
	case pgPromoteBeforePgPromote:
		return "promote-before-pg-promote"
	case pgPromoting:
		return "promoting"
	case pgPromoteAfterPgPromote:
		return "promote-after-pg-promote"
	case pgUnresponsiveBriefly:
		return "unresponsive-briefly"
	case pgUnresponsive:
		return "unresponsive"
	case pgDown:
		return "down"
	}
	panic(fmt.Sprintf("unknown postgres state %d", int(p)))
}

// followerState is what a follower reports about its replication from the
// leader. Every follower knows the shard's rule.
type followerState int

const (
	// Streaming WAL from the leader with fresh keepalives.
	fsStreaming followerState = iota
	// Says it is streaming from the leader, but its last message is old.
	fsStaleKeepalive
	// Configured for the leader, but its WAL receiver isn't running.
	fsNotStreaming
	// Streaming from some other primary.
	fsOtherPrimary
	// Configured for the leader and not streaming, and refusing recruitment
	// (cohort-ineligible).
	fsIneligible
	// No recent report from it.
	fsNotSeen
)

var allFollowerStates = []followerState{fsStreaming, fsStaleKeepalive, fsNotStreaming, fsOtherPrimary, fsIneligible, fsNotSeen}

func (f followerState) String() string {
	switch f {
	case fsStreaming:
		return "streaming"
	case fsStaleKeepalive:
		return "stale-keepalive"
	case fsNotStreaming:
		return "not-streaming"
	case fsOtherPrimary:
		return "other-primary"
	case fsIneligible:
		return "ineligible"
	case fsNotSeen:
		return "not-seen"
	}
	panic(fmt.Sprintf("unknown follower state %d", int(f)))
}

// quorumCommit is the newest time any pooler reports a write committed by a
// quorum of the cohort (from the leader's heartbeat).
type quorumCommit int

const (
	qcAbsent quorumCommit = iota
	qcFresh
	qcStale
)

var allQuorumCommits = []quorumCommit{qcAbsent, qcFresh, qcStale}

func (q quorumCommit) String() string {
	switch q {
	case qcAbsent:
		return "absent"
	case qcFresh:
		return "fresh"
	case qcStale:
		return "stale"
	}
	panic(fmt.Sprintf("unknown quorum commit %d", int(q)))
}

// stepDown is how the leader asks to be replaced.
type stepDown int

const (
	stepDownNone stepDown = iota
	// It reports itself cohort-ineligible (e.g. shutting down).
	stepDownIneligible
	// It requests demotion for its current term (e.g. a switchover).
	stepDownRequested
	// It requests demotion for a term it no longer leads.
	stepDownRequestedEarlierTerm
)

// leaderCase is one shard state, centered on its leader.
type leaderCase struct {
	observed     bool // multiorch holds a fresh report from the leader
	situation    situation
	postgres     postgresState
	ruleFresh    bool // the shard's highest rule is younger than the follower connect grace and the promotion grace (else older than both)
	followers    [2]followerState
	quorumCommit quorumCommit
	walArriving  bool // streaming followers report WAL arriving from the leader just now
	stepDown     stepDown
	prefersNot   bool // the leader declares it would rather not lead (a tie-break only)
	tombstoned   bool // the leader finished a graceful shutdown
	static       bool // the leader leads without consensus (minigres)
	noLeader     bool // the shard's rule has a cohort but names no leader
	requireAll   bool // the policy needs all three members, not any two
}

// healthyLeader is the base case: an observed leader leading by its own
// decided rule, as a primary, with both followers streaming.
func healthyLeader() leaderCase {
	return leaderCase{observed: true, situation: sitLeads, postgres: pgPrimary}
}

// decisionTableNow is fixed so the table is the same on every run.
var decisionTableNow = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

var (
	dtShardRef  = &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "0"}
	dtLeader    = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "leader"}
	dtPrior     = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "prior"}
	dtFollower1 = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "follower-1"}
	dtFollower2 = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "follower-2"}
)

const (
	dtLeaderHost = "leader-host"
	dtOtherHost  = "other-host"
	dtPort       = 5432
)

// ruleMaker builds the case's rules, which share a creation time and policy.
type ruleMaker struct {
	createdAt time.Time
	required  int32
}

// rule is a rule at term.subterm naming leader, over the shard's cohort.
func (m ruleMaker) rule(term, subterm int64, leader *clustermetadatapb.ID) *clustermetadatapb.ShardRule {
	return &clustermetadatapb.ShardRule{
		RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: subterm},
		LeaderId:      leader,
		CohortMembers: []*clustermetadatapb.ID{dtLeader, dtFollower1, dtFollower2},
		DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{
			QuorumType:    clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N,
			RequiredCount: m.required,
		},
		CreationTime: timestamppb.New(m.createdAt),
	}
}

// consensusFor returns, for sit: the shard's decided rule, the leader's WAL
// position, the rule it was told by RPC (or nil), and the recruit it accepted
// (or nil).
func (m ruleMaker) consensusFor(sit situation) (shard, wal, told *clustermetadatapb.RulePosition, recruit *clustermetadatapb.TermRevocation) {
	selfAt5, priorAt5, selfAt6 := m.rule(5, 0, dtLeader), m.rule(5, 0, dtPrior), m.rule(6, 0, dtLeader)
	recruitedFor6 := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm: 6,
		OutgoingRule:     &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
	}
	decided := func(r *clustermetadatapb.ShardRule) *clustermetadatapb.RulePosition {
		return &clustermetadatapb.RulePosition{Decision: r}
	}
	switch sit {
	case sitLeads:
		return decided(selfAt5), decided(selfAt5), nil, nil
	case sitOwnChangePending:
		return decided(selfAt5), &clustermetadatapb.RulePosition{Decision: selfAt5, Proposal: m.rule(5, 1, dtLeader)}, nil, nil
	case sitToldToTakeOver:
		toldTo := &clustermetadatapb.RulePosition{Decision: priorAt5, Proposal: selfAt6}
		return decided(priorAt5), decided(priorAt5), toldTo, recruitedFor6
	case sitTakeoverProposed:
		toldTo := &clustermetadatapb.RulePosition{Decision: priorAt5, Proposal: selfAt6}
		return decided(priorAt5), toldTo, toldTo, recruitedFor6
	case sitRePromoted:
		return decided(selfAt5), decided(selfAt5), &clustermetadatapb.RulePosition{Decision: selfAt5, Proposal: selfAt6}, recruitedFor6
	case sitRecruitedByOther:
		return decided(selfAt5), decided(selfAt5), nil, recruitedFor6
	case sitNeverLearned:
		return decided(selfAt5), decided(m.rule(4, 0, dtPrior)), nil, nil
	}
	panic(fmt.Sprintf("unknown situation %d", int(sit)))
}

// buildLeaderCase builds the shard snapshot for c.
func buildLeaderCase(c leaderCase) *snapshot.Shard {
	now := decisionTableNow
	m := ruleMaker{createdAt: now.Add(-time.Hour), required: 2}
	if c.ruleFresh {
		m.createdAt = now.Add(-5 * time.Second)
	}
	if c.requireAll {
		m.required = 3
	}
	shardRule, wal, told, recruit := m.consensusFor(c.situation)
	if c.noLeader {
		shardRule = &clustermetadatapb.RulePosition{Decision: m.rule(6, 0, nil)}
	}

	leader := &multiorchdatapb.PoolerHealthState{
		Multipooler: &clustermetadatapb.Multipooler{
			Id: dtLeader, ShardRef: dtShardRef, Hostname: dtLeaderHost,
			PortMap: map[string]int32{"postgres": dtPort},
		},
		Status: &multipoolermanagerdatapb.Status{},
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id:              dtLeader,
			CurrentPosition: &clustermetadatapb.PoolerPosition{Position: wal, Lsn: "0/1"},
			TermRevocation:  recruit,
		},
	}
	if told != nil {
		leader.ConsensusStatus.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: told}
	}
	if c.observed {
		leader.LastSeen = timestamppb.New(now)
		leader.Status.IsInitialized = true
	}
	setCasePostgres(leader, c.postgres, now)
	setCaseStepDown(leader, c.stepDown)
	setCasePrefersNot(leader, c.prefersNot)
	setCaseLeaderQuorumCommit(leader, c.quorumCommit, now)

	sa := newTestShard(&snapshot.Shard{
		ShardRef:           dtShardRef,
		Now:                now,
		AvailabilityPolicy: DefaultAvailabilityPolicy(),
		Poolers: []*multiorchdatapb.PoolerHealthState{
			caseFollower(dtFollower1, c.followers[0], shardRule, c, now),
			caseFollower(dtFollower2, c.followers[1], shardRule, c, now),
		},
	}, shardRule, leader)
	if c.static {
		leader.Multipooler.LeadershipMode = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_STATIC
	}
	if c.tombstoned {
		sa.TombstoneIDs = map[topoclient.ComponentID]struct{}{topoclient.ComponentIDString(dtLeader): {}}
	}
	return sa
}

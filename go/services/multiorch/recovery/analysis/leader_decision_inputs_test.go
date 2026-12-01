// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// How a pooler reports each state of the decision table. When a report's
// format changes, only this file should.

// availability returns h's availability status, creating it if absent.
func availability(h *multiorchdatapb.PoolerHealthState) *clustermetadatapb.AvailabilityStatus {
	if h.AvailabilityStatus == nil {
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{}
	}
	return h.AvailabilityStatus
}

// setCasePostgres reports postgres in state p as a pooler does at now: in
// Status for older readers, and as facts.
func setCasePostgres(h *multiorchdatapb.PoolerHealthState, p postgresState, now time.Time) {
	facts := &clustermetadatapb.AvailabilityFacts{
		RecoveryMode:   clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN,
		PromoteRunning: new(p.promoteRunning()),
	}
	availability(h).Facts = facts
	s := h.Status
	switch p {
	case pgPrimary, pgStandby:
		s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY
		if p == pgStandby {
			s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
		}
		s.PostgresRunning, s.PostgresReady = true, true
		h.LastPostgresReadyTime = timestamppb.New(now)
		facts.RecoveryMode = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY
		if p == pgStandby {
			facts.RecoveryMode = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY
		}
	case pgPromoteBeforePgPromote:
		s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
		s.PostgresRunning, s.PostgresReady = true, true
		h.LastPostgresReadyTime = timestamppb.New(now)
		facts.RecoveryMode = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY
	case pgPromoteAfterPgPromote:
		// Status says PROMOTING until postgres accepts connections.
		s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING
		s.PostgresRunning = true
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-time.Second))
		facts.RecoveryMode = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY
	case pgPromoting:
		// Still in recovery until pg_promote completes.
		facts.RecoveryMode = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY
		s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING
		s.PostgresRunning = true
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-time.Second))
	case pgUnresponsiveBriefly:
		s.PostgresRunning = true
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-time.Second))
	case pgUnresponsive:
		s.PostgresRunning = true
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-time.Hour))
	case pgDown:
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-time.Hour))
	default:
		panic(fmt.Sprintf("unknown postgres state %d", int(p)))
	}
}

// setCaseStepDown reports how the leader asks to be replaced.
func setCaseStepDown(h *multiorchdatapb.PoolerHealthState, s stepDown) {
	switch s {
	case stepDownNone:
	case stepDownIneligible:
		availability(h).CohortEligibilityStatus = &clustermetadatapb.CohortEligibilityStatus{
			Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
		}
	case stepDownRequested, stepDownRequestedEarlierTerm:
		term := h.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision().GetRuleNumber().GetCoordinatorTerm()
		if s == stepDownRequestedEarlierTerm {
			term--
		}
		availability(h).LeadershipStatus = &clustermetadatapb.LeadershipStatus{
			LeaderTerm: term,
			Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
		}
	default:
		panic(fmt.Sprintf("unknown step-down %d", int(s)))
	}
}

// setCasePrefersNot reports the leader's leadership preference.
func setCasePrefersNot(h *multiorchdatapb.PoolerHealthState, prefersNot bool) {
	if !prefersNot {
		return
	}
	availability(h).Intent = &clustermetadatapb.AvailabilityIntent{
		LeadershipPreference: clustermetadatapb.LeadershipPreference_LEADERSHIP_PREFERENCE_PREFER_NOT,
	}
}

// quorumCommitTime is when the last quorum commit happened, or nil.
func quorumCommitTime(q quorumCommit, now time.Time) *timestamppb.Timestamp {
	switch q {
	case qcAbsent:
		return nil
	case qcFresh:
		return timestamppb.New(now.Add(-time.Second))
	case qcStale:
		return timestamppb.New(now.Add(-time.Hour))
	}
	panic(fmt.Sprintf("unknown quorum commit %d", int(q)))
}

// setCaseLeaderQuorumCommit reports the leader's last quorum commit.
func setCaseLeaderQuorumCommit(h *multiorchdatapb.PoolerHealthState, q quorumCommit, now time.Time) {
	if ts := quorumCommitTime(q, now); ts != nil {
		h.Status.PrimaryStatus = &multipoolermanagerdatapb.PrimaryStatus{QuorumCommitTs: ts}
	}
}

// caseFollower is a follower in state f that knows the shard's rule.
func caseFollower(id *clustermetadatapb.ID, f followerState, rule *clustermetadatapb.RulePosition, c leaderCase, now time.Time) *multiorchdatapb.PoolerHealthState {
	h := &multiorchdatapb.PoolerHealthState{
		Multipooler: &clustermetadatapb.Multipooler{Id: id, ShardRef: dtShardRef},
		LastSeen:    timestamppb.New(now),
		Status:      &multipoolermanagerdatapb.Status{IsInitialized: true},
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id:              id,
			CurrentPosition: &clustermetadatapb.PoolerPosition{Position: rule, Lsn: "0/1"},
		},
	}
	streaming := &multipoolermanagerdatapb.StandbyReplicationStatus{
		PrimaryConnInfo:    &multipoolermanagerdatapb.PrimaryConnInfo{Host: dtLeaderHost, Port: dtPort},
		LastReceiveLsn:     "0/1",
		WalReceiverStatus:  "streaming",
		LastMsgReceiveTime: timestamppb.New(now),
		QuorumCommitTs:     quorumCommitTime(c.quorumCommit, now),
	}
	if c.walArriving {
		streaming.LastReceiveLsnAdvanceTime = timestamppb.New(now)
	}
	notStreaming := &multipoolermanagerdatapb.StandbyReplicationStatus{
		PrimaryConnInfo: &multipoolermanagerdatapb.PrimaryConnInfo{Host: dtLeaderHost, Port: dtPort},
	}
	switch f {
	case fsStreaming:
		h.Status.ReplicationStatus = streaming
	case fsStaleKeepalive:
		streaming.LastMsgReceiveTime = timestamppb.New(now.Add(-time.Hour))
		streaming.LastReceiveLsnAdvanceTime = nil
		h.Status.ReplicationStatus = streaming
	case fsNotStreaming:
		h.Status.ReplicationStatus = notStreaming
	case fsOtherPrimary:
		streaming.PrimaryConnInfo.Host = dtOtherHost
		h.Status.ReplicationStatus = streaming
	case fsIneligible:
		h.Status.ReplicationStatus = notStreaming
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{
			CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
				Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
			},
		}
	case fsNotSeen:
		h.LastSeen = timestamppb.New(now.Add(-time.Hour))
		h.Status.ReplicationStatus = notStreaming
	default:
		panic(fmt.Sprintf("unknown follower state %d", int(f)))
	}
	return h
}

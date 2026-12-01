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

package store

import (
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// This file adapts reports from older poolers. Delete it once no supported
// pooler predates AvailabilityStatus.facts.

// fillLegacyFacts fills, from Status, the facts that poolers predating
// AvailabilityFacts report only there, so HA decisions read one place. It never
// overwrites a fact the pooler reported:
//   - no recovery_mode: PRIMARY or STANDBY in Status gives it;
//   - no promote_running: PROMOTING in Status (which older poolers report only
//     during pg_promote) means it is running; otherwise it stays unreported.
func fillLegacyFacts(h *multiorchdatapb.PoolerHealthState) {
	legacy := h.GetStatus().GetPostgresStatus()
	var mode clustermetadatapb.PostgresRecoveryMode
	switch legacy {
	case multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY:
		mode = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_PRIMARY
	case multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY:
		mode = clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_IN_RECOVERY
	}
	promoting := legacy == multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING

	facts := h.GetAvailabilityStatus().GetFacts()
	fillMode := mode != clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN &&
		facts.GetRecoveryMode() == clustermetadatapb.PostgresRecoveryMode_POSTGRES_RECOVERY_MODE_UNKNOWN
	fillPromote := promoting && (facts == nil || facts.PromoteRunning == nil)
	if !fillMode && !fillPromote {
		return
	}
	if h.AvailabilityStatus == nil {
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{}
	}
	if h.AvailabilityStatus.Facts == nil {
		h.AvailabilityStatus.Facts = &clustermetadatapb.AvailabilityFacts{}
	}
	if fillMode {
		h.AvailabilityStatus.Facts.RecoveryMode = mode
	}
	if fillPromote {
		h.AvailabilityStatus.Facts.PromoteRunning = new(true)
	}
}

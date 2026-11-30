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

package snapshot

import (
	"google.golang.org/protobuf/proto"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// This file adapts reports from older poolers. Delete it once no supported
// pooler predates AvailabilityStatus.facts.

// withLegacyFacts returns av with postgres status copied from Status when an
// older pooler reports it only there. Delete once every supported pooler
// reports AvailabilityStatus.facts.
func withLegacyFacts(av *clustermetadatapb.AvailabilityStatus, st clustermetadatapb.PostgresStatus) *clustermetadatapb.AvailabilityStatus {
	if st == clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN ||
		av.GetFacts().GetPostgresStatus() != clustermetadatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN {
		return av
	}
	filled := &clustermetadatapb.AvailabilityStatus{}
	if av != nil {
		filled = proto.Clone(av).(*clustermetadatapb.AvailabilityStatus)
	}
	if filled.Facts == nil {
		filled.Facts = &clustermetadatapb.AvailabilityFacts{}
	}
	filled.Facts.PostgresStatus = st
	return filled
}

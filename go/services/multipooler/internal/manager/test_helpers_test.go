// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/poolerrecord"
)

// newRecordFromProto returns a poolerrecord.Record with no topo store,
// suitable for tests that need a manager constructed via struct literal. It
// panics if the seed violates the record invariant — test protos are
// programmer-supplied, so a violation is a test bug, not a runtime condition.
func newRecordFromProto(mp *clustermetadatapb.Multipooler) *poolerrecord.Record {
	r, err := poolerrecord.New(newTestLogger(), nil, mp)
	if err != nil {
		panic(err)
	}
	return r
}

// publishRecord writes the record's current state to its topo store before it
// returns: Unregister makes a final synchronous publish. Call it once per record.
func publishRecord(t *testing.T, r *poolerrecord.Record) {
	t.Helper()
	r.Register(t.Context(), func(string) {})
	r.Unregister(t.Context(), nil)
}

// captureTopo keeps the last record published to it.
type captureTopo struct {
	topoclient.Store
	published *clustermetadatapb.Multipooler
}

func (c *captureTopo) RegisterMultipooler(_ context.Context, mp *clustermetadatapb.Multipooler, _ bool) error {
	c.published = mp
	return nil
}

func (c *captureTopo) ConnRecoveries(context.Context, string) (<-chan struct{}, error) {
	return nil, nil
}

// publishedForm returns what the topology would hold once mp is published.
func publishedForm(t *testing.T, mp *clustermetadatapb.Multipooler) *clustermetadatapb.Multipooler {
	t.Helper()
	ts := &captureTopo{}
	r, err := poolerrecord.New(newTestLogger(), ts, mp)
	require.NoError(t, err)
	publishRecord(t, r)
	return ts.published
}

// newActionLockedCtx returns a context that satisfies actionlock.AssertActionLockHeld,
// and releases the lock automatically when the test ends.
func newActionLockedCtx(t *testing.T) context.Context {
	t.Helper()
	al := actionlock.NewActionLock()
	ctx, err := al.Acquire(t.Context(), "test")
	require.NoError(t, err)
	t.Cleanup(func() { al.Release(ctx) })
	return ctx
}

// syncBuffer is a bytes.Buffer that is safe to read while a logger writes to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// setPoolerTypeForTest mutates the pooler type on the manager's record while
// holding the manager's action lock. Used by tests that need to put the
// manager into a specific topology state before exercising an RPC.
func setPoolerTypeForTest(t *testing.T, pm *MultipoolerManager, poolerType clustermetadatapb.PoolerType) {
	t.Helper()
	ctx, err := pm.actionLock.Acquire(t.Context(), "test-set-type")
	require.NoError(t, err)
	defer pm.actionLock.Release(ctx)
	require.NoError(t, pm.record.Mutate(ctx, func(s *poolerrecord.MutableState) {
		// Type is derived from routing_state: a PRIMARY carries a PRIMARY
		// routing_state, any other type carries none.
		if poolerType == clustermetadatapb.PoolerType_PRIMARY {
			s.RoutingState = &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY}
		} else {
			s.RoutingState = nil
		}
	}))
}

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

package shardedsetup

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestShardFailoverWithoutEtcd fails over a shard that does not hold the
// catalog, first with etcd up and then with etcd stopped. No process restarts
// but the killed postgres, so the shard should take writes again both times.
//
// Uses an isolated cluster: it stops etcd.
func TestShardFailoverWithoutEtcd(t *testing.T) {
	skipUnlessIntegration(t)

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithTableGroupSpec(shardsetup.TableGroupSpec{Name: "commerce", PoolersPerShard: 3}),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)

	sh := setup.TableGroup(t, "commerce").Shards[0]
	requireTakesWrites(t, sh, "CREATE TABLE public.failover_writes (at timestamptz DEFAULT now())")

	failover := func(t *testing.T) {
		old := sh.RefreshPrimary(t).Name
		sh.KillPostgres(t, old)
		sh.WaitForNewPrimary(t, old, utils.ScaleTimeout(60*time.Second))
		requireTakesWrites(t, sh, "INSERT INTO public.failover_writes DEFAULT VALUES")
		sh.WaitForServing(t, utils.ScaleTimeout(2*time.Minute))
	}

	if !t.Run("etcd up", failover) {
		return
	}
	setup.StopEtcd(t)
	t.Run("etcd stopped", failover)
}

// requireTakesWrites waits until sh's primary pooler runs query. It asks the
// pooler rather than postgres, which would skip the pooler's admission checks.
func requireTakesWrites(t *testing.T, sh *shardsetup.ProvisionedShard, query string) {
	t.Helper()
	primary := sh.Primary(t)
	client, err := shardsetup.NewMultipoolerClient(primary.Multipooler.GrpcPort)
	require.NoError(t, err)
	defer client.Close()

	start := time.Now()
	deadline := start.Add(utils.ScaleTimeout(45 * time.Second))
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, err := client.Pooler.ExecuteQuery(ctx, query, 1)
		cancel()
		if err == nil {
			t.Logf("%s took a write after %s", primary.Name, time.Since(start).Round(time.Millisecond))
			return
		}
		require.False(t, time.Now().After(deadline), "%s, primary of %s, refused writes for %s: %v", primary.Name, sh, time.Since(start), err)
		time.Sleep(250 * time.Millisecond)
	}
}

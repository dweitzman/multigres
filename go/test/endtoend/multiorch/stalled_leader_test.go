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

package multiorch

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestStalledLeaderResumesWhenStandbyReturns stops Postgres in every cell but the
// leader's, so commits wait, then brings back one standby. The leader and that standby
// satisfy the policy, so writes should work again.
func TestStalledLeaderResumesWhenStandbyReturns(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping end-to-end test (no postgres binaries)")
	}
	t.Run("short stall", func(t *testing.T) { testStalledLeaderResumes(t, 5*time.Second) })
	t.Run("long stall", func(t *testing.T) { testStalledLeaderResumes(t, 35*time.Second) })
}

func testStalledLeaderResumes(t *testing.T, stall time.Duration) {
	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithPoolerCells("cell-1", "cell-1", "cell-2", "cell-2", "cell-3", "cell-3"),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithDurabilityPolicy("MULTI_CELL_AT_LEAST_2"),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)
	var names []string
	for name := range setup.Multipoolers {
		names = append(names, name)
	}
	waitForCohortMembership(t, setup, names, 30*time.Second)
	leader := setup.RefreshPrimary(t).Name
	cellOf := func(name string) string { return setup.GetMultipoolerInstance(name).Multipooler.Cell }

	// Cancelling a commit that waits for a standby makes Postgres report success, so a
	// slow insert counts as a failure.
	insert := func(name string) error {
		inst := setup.GetMultipoolerInstance(name)
		db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres sslmode=disable connect_timeout=2 password=%s",
			filepath.Join(inst.Pgctld.PoolerDir, "pg_sockets"), inst.Pgctld.PgPort, shardsetup.TestPostgresPassword))
		if err != nil {
			return err
		}
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		_, err = db.ExecContext(ctx, "INSERT INTO w VALUES (now())")
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	db := connectToPostgres(t, filepath.Join(setup.GetMultipoolerInstance(leader).Pgctld.PoolerDir, "pg_sockets"), setup.GetMultipoolerInstance(leader).Pgctld.PgPort)
	_, err := db.Exec("CREATE TABLE w (at timestamptz)")
	require.NoError(t, err)
	db.Close()
	require.NoError(t, insert(leader))

	var returning string
	var resume func()
	for _, name := range names {
		if cellOf(name) != cellOf(leader) {
			r := setup.StopPostgres(t, name, "immediate")
			if returning == "" {
				returning, resume = name, r
			}
		}
	}
	t.Logf("leader %s in %s has no standby in another cell for %s", leader, cellOf(leader), stall)
	time.Sleep(stall)
	t.Logf("insert during the stall: %v", insert(leader))
	resume()
	start := time.Now()
	require.Eventually(t, func() bool {
		for _, name := range names {
			if err := insert(name); err == nil {
				t.Logf("%s took a write %s after %s returned", name, time.Since(start).Round(time.Second), returning)
				return true
			} else if time.Since(start) > 50*time.Second {
				t.Logf("%s: %v", name, err)
			}
		}
		return false
	}, utils.ScaleTimeout(60*time.Second), time.Second, "no node took writes after %s returned", returning)
}

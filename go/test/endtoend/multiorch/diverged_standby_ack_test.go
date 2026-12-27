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

// TestDivergedStandbyDoesNotAcknowledgeWrites checks that a standby which missed a
// failover, and holds WAL the failover abandoned, never makes a commit on the new
// leader look durable. Postgres counts a standby by its flush LSN, which says
// nothing about whose WAL that is.
//
// The old leader's cell fails while its standby in the same cell holds WAL no other
// cell has. The other cells elect a leader without it, and then it returns. The
// last case is the same without the extra WAL.
func TestDivergedStandbyDoesNotAcknowledgeWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping end-to-end test (no postgres binaries)")
	}
	t.Run("diverged", func(t *testing.T) { testStandbyReturnsAfterMissedFailover(t, 6_000_000) })
	t.Run("diverged into a later segment", func(t *testing.T) { testStandbyReturnsAfterMissedFailover(t, 24_000_000) })
	t.Run("diverged by several segments", func(t *testing.T) { testStandbyReturnsAfterMissedFailover(t, 72_000_000) })
	t.Run("not diverged", func(t *testing.T) { testStandbyReturnsAfterMissedFailover(t, 0) })
}

func testStandbyReturnsAfterMissedFailover(t *testing.T, extraWALBytes int) {
	diverged := extraWALBytes > 0
	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithPoolerCells("cell-1", "cell-1", "cell-2", "cell-2", "cell-3", "cell-3"),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithDurabilityPolicy("MULTI_CELL_AT_LEAST_2"),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)

	connect := func(name string) *sql.DB {
		inst := setup.GetMultipoolerInstance(name)
		return connectToPostgres(t, filepath.Join(inst.Pgctld.PoolerDir, "pg_sockets"), inst.Pgctld.PgPort)
	}
	cellOf := func(name string) string { return setup.GetMultipoolerInstance(name).Multipooler.Cell }

	var names []string
	for name := range setup.Multipoolers {
		names = append(names, name)
	}
	waitForCohortMembership(t, setup, names, 30*time.Second)
	oldLeader := setup.RefreshPrimary(t).Name
	var stale string
	var otherCells []string
	for _, name := range names {
		switch {
		case name == oldLeader:
		case cellOf(name) == cellOf(oldLeader):
			stale = name
		default:
			otherCells = append(otherCells, name)
		}
	}
	t.Logf("old leader %s and standby %s are in %s", oldLeader, stale, cellOf(oldLeader))

	oldDB := connect(oldLeader)
	defer oldDB.Close()
	// Start a new WAL segment, so that the fork and the extra WAL share it.
	_, err := oldDB.Exec("SELECT pg_switch_wal()")
	require.NoError(t, err)
	_, err = oldDB.Exec("CREATE TABLE acked (id int PRIMARY KEY)")
	require.NoError(t, err)

	setup.DisableRecovery(t, "multiorch")

	resume := make(map[string]func())
	var extraEnd string
	if diverged {
		// Only the standby in the leader's own cell receives this WAL.
		for _, name := range otherCells {
			resume[name] = setup.StopPostgres(t, name, "fast")
		}
		_, err = oldDB.Exec(fmt.Sprintf(
			"SET synchronous_commit = local; SELECT pg_logical_emit_message(false, 'extra', repeat('x', %d)); CREATE TABLE extra ()", extraWALBytes))
		require.NoError(t, err)
		require.NoError(t, oldDB.QueryRow("SELECT pg_current_wal_flush_lsn()::text").Scan(&extraEnd))
		staleDB := connect(stale)
		require.Eventually(t, func() bool {
			var received bool
			err := staleDB.QueryRow("SELECT pg_last_wal_receive_lsn() >= $1::pg_lsn", extraEnd).Scan(&received)
			return err == nil && received
		}, utils.ScaleTimeout(20*time.Second), 100*time.Millisecond, "%s should receive the extra WAL", stale)
		staleDB.Close()
	}

	// The whole cell goes down, the standby first so that it receives nothing more,
	// and the others elect a leader.
	resume[stale] = setup.StopPostgres(t, stale, "immediate")
	resume[oldLeader] = setup.StopPostgres(t, oldLeader, "immediate")
	if diverged {
		for _, name := range otherCells {
			resume[name]()
		}
	}
	setup.EnableRecovery(t, "multiorch")
	var newLeader string
	require.Eventually(t, func() bool {
		inst, ok := setup.TryFindPrimary(t)
		if !ok || inst.Name == oldLeader {
			return false
		}
		newLeader = inst.Name
		return true
	}, utils.ScaleTimeout(60*time.Second), time.Second, "another cell should elect a leader")
	newDB := connect(newLeader)
	defer newDB.Close()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := newDB.ExecContext(ctx, "INSERT INTO acked VALUES (1) ON CONFLICT DO NOTHING")
		return err == nil
	}, utils.ScaleTimeout(30*time.Second), time.Second, "%s should take writes", newLeader)
	t.Logf("new leader %s is in %s", newLeader, cellOf(newLeader))

	// The third cell goes down, so only the returning standby can acknowledge.
	var third []string
	for _, name := range otherCells {
		if cellOf(name) != cellOf(newLeader) {
			third = append(third, name)
			resume[name] = setup.StopPostgres(t, name, "immediate")
		}
	}

	type ack struct {
		err error
		lsn string
	}
	acked := make(chan ack, 1)
	start := time.Now()
	// One connection, so that the driver does not retry the insert if it breaks.
	conn, err := newDB.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	go func() {
		_, err := conn.ExecContext(t.Context(), "INSERT INTO acked VALUES (2)")
		var lsn string
		_ = newDB.QueryRow("SELECT pg_current_wal_flush_lsn()::text").Scan(&lsn)
		acked <- ack{err, lsn}
	}()
	select {
	case got := <-acked:
		t.Fatalf("commit returned with no standby in another cell: %+v", got)
	case <-time.After(5 * time.Second):
	}
	t.Logf("commit waits, as it should; bringing %s back", stale)
	resume[stale]()

	// Sample what the leader sees until the commit returns.
	var got ack
	last := ""
	for waiting := true; waiting; {
		select {
		case got = <-acked:
			waiting = false
		case <-time.After(20 * time.Millisecond):
			require.Less(t, time.Since(start), utils.ScaleTimeout(120*time.Second), "commit never returned")
		}
		var row sql.NullString
		_ = newDB.QueryRow(`SELECT string_agg(concat_ws(' ', application_name, state, sync_state, 'sent', sent_lsn, 'flush', flush_lsn), '; ')
			FROM pg_stat_replication`).Scan(&row)
		if row.String != last {
			last = row.String
			t.Logf("%s leader sees: %s", time.Since(start).Round(time.Millisecond), last)
		}
	}
	t.Logf("commit returned after %s: err=%v, leader's WAL ends at %s, abandoned WAL ends at %s",
		time.Since(start).Round(time.Millisecond), got.err, got.lsn, extraEnd)
	if got.err != nil {
		// The client was not told that the write committed, so it may be lost.
		require.True(t, diverged, "the commit should succeed when the standby has not diverged")
		return
	}

	// The leader's cell fails at once. One cell lost is what the policy tolerates.
	for _, name := range names {
		if cellOf(name) == cellOf(newLeader) {
			_ = setup.StopPostgres(t, name, "immediate")
		}
	}
	for _, name := range append(third, oldLeader) {
		resume[name]()
	}
	var finalLeader string
	require.Eventually(t, func() bool {
		inst, ok := setup.TryFindPrimary(t)
		if !ok || cellOf(inst.Name) == cellOf(newLeader) {
			return false
		}
		finalLeader = inst.Name
		return true
	}, utils.ScaleTimeout(90*time.Second), time.Second, "the surviving cells should elect a leader")
	finalDB := connect(finalLeader)
	defer finalDB.Close()
	var ids string
	require.NoError(t, finalDB.QueryRow("SELECT string_agg(id::text, ',' ORDER BY id) FROM acked").Scan(&ids))
	t.Logf("final leader %s has rows %s", finalLeader, ids)
	require.Equal(t, "1,2", ids, "a write whose commit succeeded must survive losing one cell")
}

/*
Copyright 2026 Codenotary Inc. All rights reserved.

SPDX-License-Identifier: BUSL-1.1
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://mariadb.com/bsl11/

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package transactions

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/codenotary/immudb/embedded/logger"
	"github.com/codenotary/immudb/embedded/sql"
	"github.com/codenotary/immudb/embedded/store"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/database"
	"github.com/stretchr/testify/require"
)

func TestNewTx(t *testing.T) {
	path := t.TempDir()

	db, err := database.NewDB("db1", nil, database.DefaultOptions().WithDBRootPath(path), logger.NewSimpleLogger("logger", os.Stdout))
	require.NoError(t, err)

	_, err = NewTransaction(context.Background(), nil, db, "session1")
	require.ErrorIs(t, err, sql.ErrIllegalArguments)

	tx, err := NewTransaction(context.Background(), sql.DefaultTxOptions(), db, "session1")
	require.NoError(t, err)
	require.NotNil(t, tx)

	err = tx.Rollback()
	require.NoError(t, err)

	_, err = tx.SQLQuery(context.Background(), nil)
	require.ErrorIs(t, err, sql.ErrNoOngoingTx)

	err = tx.SQLExec(context.Background(), nil)
	require.ErrorIs(t, err, sql.ErrNoOngoingTx)

	err = tx.Rollback()
	require.ErrorIs(t, err, sql.ErrNoOngoingTx)

	_, err = tx.Commit(context.Background())
	require.ErrorIs(t, err, sql.ErrNoOngoingTx)
}

// A statement that fails before reaching the engine (a parse error, for example)
// must leave the ongoing transaction untouched: the engine never got a chance to
// cancel it, so dropping the reference here would orphan it together with the
// snapshots it holds. See issue #2127.
func TestSQLExecPreExecutionErrorKeepsTxOpen(t *testing.T) {
	db, err := database.NewDB("db1", nil, database.DefaultOptions().WithDBRootPath(t.TempDir()), logger.NewSimpleLogger("logger", os.Stdout))
	require.NoError(t, err)

	tx, err := NewTransaction(context.Background(), sql.DefaultTxOptions(), db, "session1")
	require.NoError(t, err)

	err = tx.SQLExec(context.Background(), &schema.SQLExecRequest{Sql: "THIS IS NOT SQL"})
	require.Error(t, err)

	require.False(t, tx.IsClosed(), "a parse error must not close the transaction")

	// the client can still roll back, which is what releases the snapshots
	require.NoError(t, tx.Rollback())
	require.True(t, tx.IsClosed())
}

// An execution-stage error is cancelled by the engine itself, so the transaction
// is expected to end up closed. Pinned here so the fix for #2127 does not quietly
// change this path.
func TestSQLExecExecutionErrorClosesTx(t *testing.T) {
	db, err := database.NewDB("db1", nil, database.DefaultOptions().WithDBRootPath(t.TempDir()), logger.NewSimpleLogger("logger", os.Stdout))
	require.NoError(t, err)

	tx, err := NewTransaction(context.Background(), sql.DefaultTxOptions(), db, "session1")
	require.NoError(t, err)

	err = tx.SQLExec(context.Background(), &schema.SQLExecRequest{Sql: "INSERT INTO nonexistent(id) VALUES (1);"})
	require.Error(t, err)

	require.True(t, tx.IsClosed(), "the engine cancels the tx on execution errors")
	require.ErrorIs(t, tx.Rollback(), sql.ErrNoOngoingTx)
}

// Repeated pre-execution failures used to leak one tbtree snapshot each, so after
// maxActiveSnapshots of them no further transaction could be opened until the
// server was restarted. See issue #2127.
func TestSQLExecPreExecutionErrorDoesNotLeakSnapshots(t *testing.T) {
	const maxActiveSnapshots = 4

	storeOpts := store.DefaultOptions().
		WithIndexOptions(store.DefaultIndexOptions().WithMaxActiveSnapshots(maxActiveSnapshots))

	db, err := database.NewDB("db1", nil,
		database.DefaultOptions().WithDBRootPath(t.TempDir()).WithStoreOptions(storeOpts),
		logger.NewSimpleLogger("logger", os.Stdout))
	require.NoError(t, err)

	// mirrors the reported production cycle: the client submits an invalid
	// statement, attempts a rollback, and carries on regardless of its outcome
	for i := 0; i < maxActiveSnapshots*2; i++ {
		tx, err := NewTransaction(context.Background(), sql.DefaultTxOptions(), db, "session1")
		require.NoErrorf(t, err, "opening a transaction failed on iteration %d: snapshots are leaking", i)

		require.Error(t, tx.SQLExec(context.Background(), &schema.SQLExecRequest{Sql: "THIS IS NOT SQL"}))

		_ = tx.Rollback()
	}
}

func TestParallelCTEQueriesInOneTx(t *testing.T) {
	db, err := database.NewDB("db1", nil, database.DefaultOptions().WithDBRootPath(t.TempDir()), logger.NewSimpleLogger("logger", os.Stdout))
	require.NoError(t, err)

	ctx := context.Background()
	_, _, err = db.SQLExec(ctx, nil, &schema.SQLExecRequest{Sql: "CREATE TABLE t (id INTEGER, PRIMARY KEY id); UPSERT INTO t (id) VALUES (1), (2), (3)"})
	require.NoError(t, err)

	tx, err := NewTransaction(ctx, sql.DefaultTxOptions(), db, "session1")
	require.NoError(t, err)
	defer tx.Rollback()

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				reader, err := tx.SQLQuery(ctx, &schema.SQLQueryRequest{Sql: "WITH c AS (SELECT id FROM t) SELECT id FROM c"})
				if err != nil {
					errs <- err
					return
				}
				n := 0
				for ; ; n++ {
					if _, err = reader.Read(ctx); err != nil {
						break
					}
				}
				reader.Close()
				if !errors.Is(err, sql.ErrNoMoreRows) || n != 3 {
					errs <- fmt.Errorf("read %d rows, err %v", n, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestEndingTxWithOpenReaderDoesNotLeakSnapshots(t *testing.T) {
	const maxActiveSnapshots = 4

	storeOpts := store.DefaultOptions().
		WithIndexOptions(store.DefaultIndexOptions().WithMaxActiveSnapshots(maxActiveSnapshots))

	ctx := context.Background()

	for _, end := range []struct {
		name string
		fn   func(tx *transaction) error
	}{
		{"rollback", func(tx *transaction) error { return tx.Rollback() }},
		{"commit", func(tx *transaction) error { _, err := tx.Commit(ctx); return err }},
		{"rollback statement", func(tx *transaction) error {
			return tx.SQLExec(ctx, &schema.SQLExecRequest{Sql: "ROLLBACK"})
		}},
	} {
		t.Run(end.name, func(t *testing.T) {
			db, err := database.NewDB("db1", nil,
				database.DefaultOptions().WithDBRootPath(t.TempDir()).WithStoreOptions(storeOpts),
				logger.NewSimpleLogger("logger", os.Stdout))
			require.NoError(t, err)

			_, _, err = db.SQLExec(ctx, nil, &schema.SQLExecRequest{Sql: "CREATE TABLE t (id INTEGER, PRIMARY KEY id); UPSERT INTO t (id) VALUES (1), (2), (3)"})
			require.NoError(t, err)

			for i := 0; i < maxActiveSnapshots*2; i++ {
				tx, err := NewTransaction(ctx, sql.DefaultTxOptions(), db, "session1")
				require.NoErrorf(t, err, "opening a transaction failed on iteration %d: snapshots are leaking", i)

				reader, err := tx.SQLQuery(ctx, &schema.SQLQueryRequest{Sql: "SELECT id FROM t"})
				require.NoError(t, err)
				_, err = reader.Read(ctx)
				require.NoError(t, err)

				require.NoError(t, end.fn(tx))
				require.True(t, tx.IsClosed())

				_, err = reader.Read(ctx)
				require.ErrorIs(t, err, sql.ErrAlreadyClosed)
				require.NoError(t, reader.Close())
			}
		})
	}
}

// blockingReader stands in for a long query: Read returns only when its context ends.
type blockingReader struct {
	sql.RowReader
	started chan struct{}
}

func (r blockingReader) Read(ctx context.Context) (*sql.Row, error) {
	close(r.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRollbackInterruptsRunningRead(t *testing.T) {
	db, err := database.NewDB("db1", nil, database.DefaultOptions().WithDBRootPath(t.TempDir()), logger.NewSimpleLogger("logger", os.Stdout))
	require.NoError(t, err)

	ctx := context.Background()
	_, _, err = db.SQLExec(ctx, nil, &schema.SQLExecRequest{Sql: "CREATE TABLE t (id INTEGER, PRIMARY KEY id)"})
	require.NoError(t, err)

	tx, err := NewTransaction(ctx, sql.DefaultTxOptions(), db, "session1")
	require.NoError(t, err)

	reader, err := tx.SQLQuery(ctx, &schema.SQLQueryRequest{Sql: "SELECT id FROM t"})
	require.NoError(t, err)
	r := reader.(*lockedReader)
	started := make(chan struct{})
	r.RowReader = blockingReader{RowReader: r.RowReader, started: started}

	readErr := make(chan error, 1)
	go func() {
		_, err := reader.Read(ctx)
		readErr <- err
	}()
	<-started

	rolledBack := make(chan error, 1)
	// the session's rollback paths read the IDs first
	go func() {
		_, _ = tx.GetID(), tx.GetSessionID()
		rolledBack <- tx.Rollback()
	}()

	select {
	case err := <-rolledBack:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Rollback waited for the running read")
	}
	require.ErrorIs(t, <-readErr, context.Canceled)
}

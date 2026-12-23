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
	"sync"

	"github.com/codenotary/immudb/embedded/sql"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/database"
	"github.com/rs/xid"
)

type transaction struct {
	mutex         sync.RWMutex
	transactionID string
	sqlTx         *sql.SQLTx
	db            database.DB
	sessionID     string
	readers       map[*lockedReader]struct{}

	// cancelled by Rollback before it waits for the lock, so a long query cannot delay it
	ctx    context.Context
	cancel context.CancelFunc
}

type Transaction interface {
	GetID() string
	IsClosed() bool
	Rollback() error
	Commit(ctx context.Context) ([]*sql.SQLTx, error)
	GetSessionID() string
	Database() database.DB
	SQLExec(ctx context.Context, request *schema.SQLExecRequest) error
	SQLQuery(ctx context.Context, request *schema.SQLQueryRequest) (sql.RowReader, error)
}

func NewTransaction(ctx context.Context, opts *sql.TxOptions, db database.DB, sessionID string) (*transaction, error) {
	if opts == nil {
		return nil, sql.ErrIllegalArguments
	}

	transactionID := xid.New().String()

	sqlTx, err := db.NewSQLTx(ctx, opts.WithExplicitClose(true))
	if err != nil {
		return nil, err
	}

	txCtx, cancel := context.WithCancel(context.Background())

	return &transaction{
		ctx:           txCtx,
		cancel:        cancel,
		sqlTx:         sqlTx,
		transactionID: transactionID,
		db:            db,
		sessionID:     sessionID,
		readers:       make(map[*lockedReader]struct{}),
	}, nil
}

// GetID takes no lock: the ID never changes, and rollback paths call it while a query holds the lock.
func (tx *transaction) GetID() string {
	return tx.transactionID
}

func (tx *transaction) IsClosed() bool {
	tx.mutex.RLock()
	defer tx.mutex.RUnlock()

	return tx.sqlTx == nil || tx.sqlTx.Closed()
}

func (tx *transaction) Rollback() error {
	tx.cancel()

	tx.mutex.Lock()
	defer tx.mutex.Unlock()

	if tx.sqlTx == nil || tx.sqlTx.Closed() {
		return sql.ErrNoOngoingTx
	}

	tx.closeReaders()

	return tx.sqlTx.Cancel()
}

func (tx *transaction) Commit(ctx context.Context) ([]*sql.SQLTx, error) {
	tx.mutex.Lock()
	defer tx.mutex.Unlock()

	if tx.sqlTx == nil || tx.sqlTx.Closed() {
		return nil, sql.ErrNoOngoingTx
	}

	tx.closeReaders()

	_, cTxs, err := tx.db.SQLExec(ctx, tx.sqlTx, &schema.SQLExecRequest{Sql: "COMMIT;"})
	if err != nil {
		return nil, err
	}

	return cTxs, nil
}

func (tx *transaction) GetSessionID() string {
	return tx.sessionID
}

func (tx *transaction) SQLExec(ctx context.Context, request *schema.SQLExecRequest) (err error) {
	tx.mutex.Lock()
	defer tx.mutex.Unlock()

	if tx.sqlTx == nil || tx.sqlTx.Closed() {
		return sql.ErrNoOngoingTx
	}

	// a statement may end the transaction, which fails while readers hold its snapshots
	tx.closeReaders()

	ntx, _, err := tx.db.SQLExec(ctx, tx.sqlTx, request)

	// A statement rejected before the engine executes it - a parse error, for
	// instance - returns no transaction while leaving the ongoing one open and
	// uncancelled. Overwriting the reference in that case orphans it along with
	// the snapshots it holds, which are then never released. On execution errors
	// the engine cancels the transaction itself, so the reference is replaced as
	// usual and the session drops it.
	if ntx != nil || tx.sqlTx.Closed() {
		tx.sqlTx = ntx
	}

	return err
}

func (tx *transaction) SQLQuery(ctx context.Context, request *schema.SQLQueryRequest) (sql.RowReader, error) {
	tx.mutex.Lock()
	defer tx.mutex.Unlock()

	if tx.sqlTx == nil || tx.sqlTx.Closed() {
		return nil, sql.ErrNoOngoingTx
	}

	ctx, done := tx.withTxCtx(ctx)
	defer done()

	reader, err := tx.db.SQLQuery(ctx, tx.sqlTx, request)
	if err != nil {
		return nil, err
	}

	r := &lockedReader{RowReader: reader, tx: tx}
	tx.readers[r] = struct{}{}
	return r, nil
}

// withTxCtx returns ctx, also cancelled when the transaction is rolled back.
func (tx *transaction) withTxCtx(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(tx.ctx, cancel)
	return ctx, func() { stop(); cancel() }
}

// closeReaders must be called with tx.mutex held.
func (tx *transaction) closeReaders() {
	for r := range tx.readers {
		r.closeLocked()
	}
}

// lockedReader holds the transaction lock for each call, so queries streamed
// from one transaction never use its SQLTx at the same time; rows are sent
// between calls, without the lock.
type lockedReader struct {
	sql.RowReader
	tx     *transaction
	closed bool
}

func (r *lockedReader) Read(ctx context.Context) (*sql.Row, error) {
	r.tx.mutex.Lock()
	defer r.tx.mutex.Unlock()
	if r.closed {
		return nil, sql.ErrAlreadyClosed
	}
	ctx, done := r.tx.withTxCtx(ctx)
	defer done()
	return r.RowReader.Read(ctx)
}

func (r *lockedReader) Columns(ctx context.Context) ([]sql.ColDescriptor, error) {
	r.tx.mutex.Lock()
	defer r.tx.mutex.Unlock()
	if r.closed {
		return nil, sql.ErrAlreadyClosed
	}
	ctx, done := r.tx.withTxCtx(ctx)
	defer done()
	return r.RowReader.Columns(ctx)
}

func (r *lockedReader) Close() error {
	r.tx.mutex.Lock()
	defer r.tx.mutex.Unlock()
	return r.closeLocked()
}

func (r *lockedReader) closeLocked() error {
	if r.closed {
		return nil
	}
	r.closed = true
	delete(r.tx.readers, r)
	return r.RowReader.Close()
}

func (tx *transaction) Database() database.DB {
	return tx.db
}

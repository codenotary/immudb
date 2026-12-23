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

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/auth"
	"github.com/codenotary/immudb/pkg/immuos"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func loginAsSysAdmin(t *testing.T, s *ImmuServer) context.Context {
	t.Helper()

	lr, err := s.Login(context.Background(), &schema.LoginRequest{
		User:     []byte(auth.SysAdminUsername),
		Password: []byte(auth.SysAdminPassword),
	})
	require.NoError(t, err)

	md := metadata.Pairs("authorization", lr.Token)

	return metadata.NewIncomingContext(context.Background(), md)
}

// TestCreateDatabaseDirCreatesDirectory checks the directory that holds a
// database store is created below the data root.
func TestCreateDatabaseDirCreatesDirectory(t *testing.T) {
	dbRootPath := t.TempDir()

	s, closer := testServer(DefaultOptions().WithDir(dbRootPath))
	defer closer()

	err := s.createDatabaseDir(dbRootPath, "db1")
	require.NoError(t, err)

	require.DirExists(t, filepath.Join(dbRootPath, "db1"))
}

// TestCreateDatabaseDirReportsMkdirFailure checks that a failure to create the
// directory is reported instead of being silently ignored. Ignoring it leaves
// the server believing a database exists while its store directory is missing.
func TestCreateDatabaseDirReportsMkdirFailure(t *testing.T) {
	dbRootPath := t.TempDir()
	expectedErr := errors.New("injected mkdir failure")

	s, closer := testServer(DefaultOptions().WithDir(dbRootPath))
	defer closer()

	standardOS, ok := s.OS.(*immuos.StandardOS)
	require.True(t, ok)

	standardOS.MkdirAllF = func(string, os.FileMode) error {
		return expectedErr
	}

	err := s.createDatabaseDir(dbRootPath, "db1")
	require.ErrorIs(t, err, expectedErr)
	require.NoDirExists(t, filepath.Join(dbRootPath, "db1"))
}

// TestCreateDatabaseDirReportsSyncFailure checks that a failure to make the
// database directory entry durable is reported instead of being ignored.
func TestCreateDatabaseDirReportsSyncFailure(t *testing.T) {
	dbRootPath := filepath.Join(t.TempDir(), "missing-root")

	s, closer := testServer(DefaultOptions().WithDir(dbRootPath))
	defer closer()

	standardOS, ok := s.OS.(*immuos.StandardOS)
	require.True(t, ok)

	// The database directory is created without its parent, so syncing the data
	// root fails.
	standardOS.MkdirAllF = func(string, os.FileMode) error {
		return nil
	}

	err := s.createDatabaseDir(dbRootPath, "db1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "could not sync root path of database 'db1'")
}

// TestCreateDatabaseV2ReportsMkdirFailure checks CreateDatabaseV2 fails instead
// of registering a database whose store directory could not be created.
func TestCreateDatabaseV2ReportsMkdirFailure(t *testing.T) {
	serverOptions := DefaultOptions().
		WithDir(t.TempDir()).
		WithMetricsServer(false).
		WithAdminPassword(auth.SysAdminPassword).
		WithSigningKey("./../../test/signer/ec1.key")

	s, closer := testServer(serverOptions)
	defer closer()

	err := s.Initialize()
	require.NoError(t, err)

	ctx := loginAsSysAdmin(t, s)

	standardOS, ok := s.OS.(*immuos.StandardOS)
	require.True(t, ok)

	expectedErr := errors.New("injected mkdir failure")
	standardOS.MkdirAllF = func(string, os.FileMode) error {
		return expectedErr
	}

	_, err = s.CreateDatabaseV2(ctx, &schema.CreateDatabaseRequest{Name: "db1"})
	require.Error(t, err)
	require.Contains(t, err.Error(), expectedErr.Error())

	require.Negative(t, s.dbList.GetId("db1"))
	require.NoDirExists(t, filepath.Join(serverOptions.Dir, "db1"))
}

// TestCreateDatabaseV2DirSurvivesReopen checks a database created through the
// server is found again, with its transaction, after the server is reopened.
func TestCreateDatabaseV2DirSurvivesReopen(t *testing.T) {
	serverOptions := DefaultOptions().
		WithDir(t.TempDir()).
		WithMetricsServer(false).
		WithAdminPassword(auth.SysAdminPassword).
		WithSigningKey("./../../test/signer/ec1.key")

	s, closer := testServer(serverOptions)
	defer closer()

	err := s.Initialize()
	require.NoError(t, err)

	ctx := loginAsSysAdmin(t, s)

	_, err = s.CreateDatabaseV2(ctx, &schema.CreateDatabaseRequest{Name: "db1"})
	require.NoError(t, err)

	uR, err := s.UseDatabase(ctx, &schema.Database{DatabaseName: "db1"})
	require.NoError(t, err)
	ctx = metadata.NewIncomingContext(
		context.Background(),
		metadata.Pairs("authorization", uR.Token),
	)

	setTx, err := s.Set(ctx, &schema.SetRequest{
		KVs: []*schema.KeyValue{{Key: []byte("k1"), Value: []byte("v1")}},
	})
	require.NoError(t, err)

	require.NoError(t, s.CloseDatabases())

	s, closer = testServer(serverOptions)
	defer closer()

	err = s.loadSystemDatabase(serverOptions.Dir, nil, s.Options.AdminPassword, false)
	require.NoError(t, err)

	err = s.loadDefaultDatabase(serverOptions.Dir, nil)
	require.NoError(t, err)

	err = s.loadUserDatabases(serverOptions.Dir, nil)
	require.NoError(t, err)

	require.GreaterOrEqual(t, s.dbList.GetId("db1"), 0)
	require.DirExists(t, filepath.Join(serverOptions.Dir, "db1"))

	db, err := s.dbList.GetByName("db1")
	require.NoError(t, err)
	defer db.Close()

	item, err := db.Get(ctx, &schema.KeyRequest{Key: []byte("k1"), SinceTx: 0})
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), item.Value)
	require.Equal(t, setTx.Id, item.Tx)
}

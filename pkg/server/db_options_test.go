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
	"testing"

	"github.com/codenotary/immudb/embedded/store"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/auth"
	"github.com/codenotary/immudb/pkg/replication"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func TestDefaultOptions(t *testing.T) {
	dir := t.TempDir()

	s, closer := testServer(DefaultOptions().WithDir(dir))
	defer closer()

	opts := s.defaultDBOptions("db1", "user")

	require.NoError(t, opts.Validate())

	opts.ReadTxPoolSize = 0
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)
}

func TestReplicaOptions(t *testing.T) {
	dir := t.TempDir()

	s, closer := testServer(DefaultOptions().WithDir(dir))
	defer closer()

	opts := s.defaultDBOptions("db1", "user")

	opts.Replica = true

	opts.PrefetchTxBufferSize = replication.DefaultPrefetchTxBufferSize
	opts.ReplicationCommitConcurrency = replication.DefaultReplicationCommitConcurrency
	opts.SyncAcks = 0

	require.NoError(t, opts.Validate())

	opts.SyncAcks = 1
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.ReplicationCommitConcurrency = 0
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.PrefetchTxBufferSize = 0
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)
}

func TestPrimaryOptions(t *testing.T) {
	dir := t.TempDir()

	s, closer := testServer(DefaultOptions().WithDir(dir))
	defer closer()

	opts := s.defaultDBOptions("db1", "user")

	opts.Replica = false

	require.NoError(t, opts.Validate())

	opts.SyncReplication = false
	opts.SyncAcks = 1
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.SyncReplication = true
	opts.SyncAcks = 0
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.AllowTxDiscarding = true
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.ReplicationCommitConcurrency = 1
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.PrefetchTxBufferSize = 100
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.PrimaryPassword = "primary-pwd"
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.PrimaryUsername = "primary-username"
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.PrimaryPort = 3323
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.PrimaryHost = "localhost"
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.PrimaryDatabase = "primarydb"
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.SyncAcks = -1
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.TruncationFrequency = -1
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.RetentionPeriod = -1
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)
}

func TestDatabaseNullableSettingsOmitsPrimaryPassword(t *testing.T) {
	dir := t.TempDir()

	s, closer := testServer(DefaultOptions().WithDir(dir))
	defer closer()

	opts := s.defaultDBOptions("db1", "user")
	opts.Replica = true
	opts.PrimaryUsername = "primary-username"
	opts.PrimaryPassword = "primary-pwd"

	rs := opts.databaseNullableSettings().ReplicationSettings
	require.Equal(t, "primary-username", rs.PrimaryUsername.GetValue())
	require.Nil(t, rs.PrimaryPassword)
}

func TestOverwriteWithExcludeCommitTime(t *testing.T) {
	s, closer := testServer(DefaultOptions().WithDir(t.TempDir()))
	defer closer()

	tests := []struct {
		name     string
		current  bool
		settings *schema.NullableBool
		wantErr  bool
	}{
		{"flip to true", false, &schema.NullableBool{Value: true}, true},
		{"flip to false", true, &schema.NullableBool{Value: false}, true},
		{"unchanged value", true, &schema.NullableBool{Value: true}, false},
		{"not provided", false, nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := s.defaultDBOptions("db1", "user")
			opts.ExcludeCommitTime = tt.current

			err := s.overwriteWith(opts, &schema.DatabaseNullableSettings{ExcludeCommitTime: tt.settings}, true)

			if tt.wantErr {
				require.ErrorIs(t, err, ErrIllegalArguments)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.current, opts.ExcludeCommitTime)
		})
	}
}

func TestValidateRejectsZeroTruncationFrequencyWithRetention(t *testing.T) {
	s, closer := testServer(DefaultOptions().WithDir(t.TempDir()))
	defer closer()

	opts := s.defaultDBOptions("db1", "user")
	opts.RetentionPeriod = Milliseconds(store.MinimumRetentionPeriod.Milliseconds())
	opts.TruncationFrequency = 0
	require.ErrorIs(t, opts.Validate(), ErrIllegalArguments)

	opts.RetentionPeriod = 0
	require.NoError(t, opts.Validate())
}

func TestUpdateDatabaseReplicationTargetRequiresPassword(t *testing.T) {
	s, closer := testServer(DefaultOptions().WithDir(t.TempDir()))
	defer closer()

	require.NoError(t, s.Initialize())

	login, err := s.Login(context.Background(), &schema.LoginRequest{
		User:     []byte(auth.SysAdminUsername),
		Password: []byte(auth.SysAdminPassword),
	})
	require.NoError(t, err)

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", login.Token))

	str := func(v string) *schema.NullableString { return &schema.NullableString{Value: v} }
	port := func(v uint32) *schema.NullableUint32 { return &schema.NullableUint32{Value: v} }

	_, err = s.CreateDatabaseV2(ctx, &schema.CreateDatabaseRequest{
		Name: "db1",
		Settings: &schema.DatabaseNullableSettings{ReplicationSettings: &schema.ReplicationNullableSettings{
			Replica:         &schema.NullableBool{Value: true},
			PrimaryDatabase: str("db1"),
			PrimaryHost:     str("127.0.0.1"),
			PrimaryPort:     port(1),
			PrimaryUsername: str("replicator"),
			PrimaryPassword: str("primary-pwd"),
		}},
	})
	require.NoError(t, err)

	update := func(rs *schema.ReplicationNullableSettings) error {
		_, err := s.UpdateDatabaseV2(ctx, &schema.UpdateDatabaseRequest{
			Database: "db1",
			Settings: &schema.DatabaseNullableSettings{ReplicationSettings: rs},
		})
		return err
	}

	replicator := s.replicators["db1"]
	require.NotNil(t, replicator)

	for _, rs := range []*schema.ReplicationNullableSettings{
		{PrimaryHost: str("localhost")},
		{PrimaryPort: port(2)},
	} {
		require.ErrorIs(t, update(rs), ErrIllegalArguments)
		require.Same(t, replicator, s.replicators["db1"], "a refused update must not interrupt replication")

		opts, err := s.loadDBOptions("db1", false)
		require.NoError(t, err)
		require.Equal(t, "127.0.0.1", opts.PrimaryHost)
		require.Equal(t, 1, opts.PrimaryPort)
	}

	require.NoError(t, update(&schema.ReplicationNullableSettings{PrimaryHost: str("127.0.0.1"), PrimaryPort: port(1)}))
	require.NoError(t, update(&schema.ReplicationNullableSettings{PrimaryPort: port(2), PrimaryPassword: str("new-pwd")}))
	require.NoError(t, update(&schema.ReplicationNullableSettings{Replica: &schema.NullableBool{Value: false}, PrimaryHost: str(""), PrimaryPort: port(0)}))
}

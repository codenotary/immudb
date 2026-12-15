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
	"encoding/json"
	"testing"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/auth"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func hashAlgorithmTestServer(t *testing.T, alg digest.Algorithm) (*ImmuServer, context.Context) {
	opts := DefaultOptions().
		WithDir(t.TempDir()).
		WithMetricsServer(false).
		WithAdminPassword(auth.SysAdminPassword).
		WithHashAlgorithm(alg)

	s, closer := testServer(opts)
	t.Cleanup(closer)

	require.NoError(t, s.Initialize())

	lr, err := s.Login(context.Background(), &schema.LoginRequest{
		User:     []byte(auth.SysAdminUsername),
		Password: []byte(auth.SysAdminPassword),
	})
	require.NoError(t, err)

	return s, metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", lr.Token))
}

func useDatabase(t *testing.T, s *ImmuServer, ctx context.Context, db string) context.Context {
	ur, err := s.UseDatabase(ctx, &schema.Database{DatabaseName: db})
	require.NoError(t, err)

	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", ur.Token))
}

func TestServerDatabaseHashAlgorithm(t *testing.T) {
	for _, alg := range []digest.Algorithm{digest.SHA256, digest.SHA384, digest.SHA512} {
		t.Run(alg.String(), func(t *testing.T) {
			s, ctx := hashAlgorithmTestServer(t, digest.SHA256)

			res, err := s.CreateDatabaseV2(ctx, &schema.CreateDatabaseRequest{
				Name:     "db1",
				Settings: &schema.DatabaseNullableSettings{HashAlgorithm: &schema.NullableString{Value: alg.String()}},
			})
			require.NoError(t, err)
			require.Equal(t, alg.String(), res.Settings.HashAlgorithm.GetValue())

			dbCtx := useDatabase(t, s, ctx, "db1")

			vtx, err := s.VerifiableSet(dbCtx, &schema.VerifiableSetRequest{
				SetRequest: &schema.SetRequest{KVs: []*schema.KeyValue{{Key: []byte("k"), Value: []byte("v")}}},
			})
			require.NoError(t, err)
			require.Len(t, vtx.Tx.Header.EH, alg.Size())

			state, err := s.CurrentState(dbCtx, nil)
			require.NoError(t, err)
			require.Len(t, state.TxHash, alg.Size())

			settings, err := s.GetDatabaseSettingsV2(dbCtx, &schema.DatabaseSettingsRequest{})
			require.NoError(t, err)
			require.Equal(t, alg.String(), settings.Settings.HashAlgorithm.GetValue())

			_, err = s.UpdateDatabaseV2(ctx, &schema.UpdateDatabaseRequest{
				Database: "db1",
				Settings: &schema.DatabaseNullableSettings{HashAlgorithm: &schema.NullableString{Value: alg.String()}},
			})
			require.ErrorIs(t, err, ErrIllegalArguments)
		})
	}
}

func TestServerDatabaseUnknownHashAlgorithm(t *testing.T) {
	s, ctx := hashAlgorithmTestServer(t, digest.SHA256)

	_, err := s.CreateDatabaseV2(ctx, &schema.CreateDatabaseRequest{
		Name:     "db1",
		Settings: &schema.DatabaseNullableSettings{HashAlgorithm: &schema.NullableString{Value: "md5"}},
	})
	require.ErrorIs(t, err, ErrIllegalArguments)
	require.ErrorContains(t, err, "md5")
}

func TestServerHashAlgorithmOption(t *testing.T) {
	s, ctx := hashAlgorithmTestServer(t, digest.SHA512)

	settings, err := s.GetDatabaseSettingsV2(useDatabase(t, s, ctx, DefaultDBName), &schema.DatabaseSettingsRequest{})
	require.NoError(t, err)
	require.Equal(t, digest.SHA512.String(), settings.Settings.HashAlgorithm.GetValue())

	alg, err := s.sysDB.HashAlgorithm()
	require.NoError(t, err)
	require.Equal(t, digest.SHA512, alg)

	for _, tc := range []struct {
		name     string
		settings *schema.DatabaseNullableSettings
		expected digest.Algorithm
	}{
		{name: "dbdefault", expected: digest.SHA512},
		{name: "dbsha256", settings: &schema.DatabaseNullableSettings{HashAlgorithm: &schema.NullableString{Value: "sha256"}}, expected: digest.SHA256},
	} {
		_, err := s.CreateDatabaseV2(ctx, &schema.CreateDatabaseRequest{Name: tc.name, Settings: tc.settings})
		require.NoError(t, err)

		settings, err := s.GetDatabaseSettingsV2(useDatabase(t, s, ctx, tc.name), &schema.DatabaseSettingsRequest{})
		require.NoError(t, err)
		require.Equal(t, tc.expected.String(), settings.Settings.HashAlgorithm.GetValue())
	}
}

func TestLoadDBOptionsWithoutHashAlgorithm(t *testing.T) {
	s, _ := hashAlgorithmTestServer(t, digest.SHA512)

	raw, err := json.Marshal(s.defaultDBOptions("db1", "user"))
	require.NoError(t, err)

	var fields map[string]any
	require.NoError(t, json.Unmarshal(raw, &fields))
	delete(fields, "hashAlgorithm")

	raw, err = json.Marshal(fields)
	require.NoError(t, err)

	_, err = s.sysDB.Set(context.Background(), &schema.SetRequest{KVs: []*schema.KeyValue{{
		Key:   append([]byte{KeyPrefixDBSettings}, "db1"...),
		Value: raw,
	}}})
	require.NoError(t, err)

	opts, err := s.loadDBOptions("db1", false)
	require.NoError(t, err)
	require.Equal(t, digest.SHA256.String(), opts.HashAlgorithm)
}

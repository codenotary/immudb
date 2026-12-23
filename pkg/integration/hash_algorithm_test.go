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

package integration

import (
	"bufio"
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/auth"
	ic "github.com/codenotary/immudb/pkg/client"
	"github.com/codenotary/immudb/pkg/client/cache"
	"github.com/codenotary/immudb/pkg/server"
	"github.com/codenotary/immudb/pkg/server/servertest"
	"github.com/codenotary/immudb/pkg/signer"
	"github.com/codenotary/immudb/pkg/stream"
	"github.com/stretchr/testify/require"
)

func setupHashAlgorithmServer(t *testing.T) *servertest.BufconnServer {
	bs := servertest.NewBufconnServer(server.
		DefaultOptions().
		WithDir(filepath.Join(t.TempDir(), "data")).
		WithAuth(true).
		WithSigningKey("./../../test/signer/ec1.key"))

	bs.Start()
	t.Cleanup(func() { bs.Stop() })

	return bs
}

// openHashAlgorithmClient opens a session on db; clients sharing stateDir share their state cache.
func openHashAlgorithmClient(t *testing.T, bs *servertest.BufconnServer, stateDir, db string) ic.ImmuClient {
	client := bs.NewClient(ic.DefaultOptions().WithDir(stateDir).WithServerSigningPubKey("./../../test/signer/ec1.pub"))

	err := client.OpenSession(context.Background(), []byte(auth.SysAdminUsername), []byte(auth.SysAdminPassword), db)
	require.NoError(t, err)
	t.Cleanup(func() { client.CloseSession(context.Background()) })

	return client
}

func createHashAlgorithmDatabase(t *testing.T, bs *servertest.BufconnServer, db string, alg digest.Algorithm) {
	client := openHashAlgorithmClient(t, bs, t.TempDir(), "defaultdb")

	_, err := client.CreateDatabaseV2(context.Background(), db, &schema.DatabaseNullableSettings{
		HashAlgorithm: &schema.NullableString{Value: alg.String()},
	})
	require.NoError(t, err)
}

func TestHashAlgorithmVerifiedOperations(t *testing.T) {
	for _, alg := range []digest.Algorithm{digest.SHA384, digest.SHA512} {
		t.Run(alg.String(), func(t *testing.T) {
			bs := setupHashAlgorithmServer(t)
			createHashAlgorithmDatabase(t, bs, "db1", alg)

			ctx := context.Background()
			stateDir := t.TempDir()
			client := openHashAlgorithmClient(t, bs, stateDir, "db1")

			res, err := client.GetDatabaseSettingsV2(ctx)
			require.NoError(t, err)
			require.Equal(t, alg.String(), res.Settings.HashAlgorithm.GetValue())

			// first contact: no local state yet
			hdr, err := client.VerifiedSet(ctx, []byte("key1"), []byte("value1"))
			require.NoError(t, err)
			require.Len(t, hdr.EH, alg.Size())

			_, err = client.VerifiedSet(ctx, []byte("key2"), []byte("value2"))
			require.NoError(t, err)

			entry, err := client.VerifiedGet(ctx, []byte("key1"))
			require.NoError(t, err)
			require.Equal(t, []byte("value1"), entry.Value)

			tx, err := client.VerifiedTxByID(ctx, hdr.Id)
			require.NoError(t, err)
			require.Equal(t, hdr.Id, tx.Header.Id)

			_, err = client.VerifiedSetReference(ctx, []byte("ref1"), []byte("key1"))
			require.NoError(t, err)

			_, err = client.VerifiedZAdd(ctx, []byte("set1"), 1, []byte("key1"))
			require.NoError(t, err)

			_, err = client.StreamVerifiedSet(ctx, []*stream.KeyValue{{
				Key:   &stream.ValueSize{Content: bufio.NewReader(bytes.NewBufferString("key3")), Size: 4},
				Value: &stream.ValueSize{Content: bufio.NewReader(bytes.NewBufferString("value3")), Size: 6},
			}})
			require.NoError(t, err)

			entry, err = client.StreamVerifiedGet(ctx, &schema.VerifiableGetRequest{KeyRequest: &schema.KeyRequest{Key: []byte("key3")}})
			require.NoError(t, err)
			require.Equal(t, []byte("value3"), entry.Value)

			_, err = client.SQLExec(ctx, "CREATE TABLE t1(id INTEGER, title VARCHAR, PRIMARY KEY id)", nil)
			require.NoError(t, err)

			_, err = client.SQLExec(ctx, "INSERT INTO t1(id, title) VALUES (1, 'title1')", nil)
			require.NoError(t, err)

			rows, err := client.SQLQuery(ctx, "SELECT id, title FROM t1", nil, true)
			require.NoError(t, err)
			require.Len(t, rows.Rows, 1)

			err = client.VerifyRow(ctx, rows.Rows[0], "t1", []*schema.SQLValue{rows.Rows[0].Values[0]})
			require.NoError(t, err)

			// a new client resumes from the state cached by the previous one
			restarted := openHashAlgorithmClient(t, bs, stateDir, "db1")

			state, err := restarted.CurrentState(ctx)
			require.NoError(t, err)
			require.Len(t, state.TxHash, alg.Size())

			entry, err = restarted.VerifiedGet(ctx, []byte("key2"))
			require.NoError(t, err)
			require.Equal(t, []byte("value2"), entry.Value)
		})
	}
}

func TestHashAlgorithmTwoDatabasesOneClient(t *testing.T) {
	bs := setupHashAlgorithmServer(t)
	createHashAlgorithmDatabase(t, bs, "db256", digest.SHA256)
	createHashAlgorithmDatabase(t, bs, "db512", digest.SHA512)

	ctx := context.Background()
	client := openHashAlgorithmClient(t, bs, t.TempDir(), "db256")

	for i := 0; i < 2; i++ {
		for _, db := range []string{"db256", "db512"} {
			_, err := client.UseDatabase(ctx, &schema.Database{DatabaseName: db})
			require.NoError(t, err)

			_, err = client.VerifiedSet(ctx, []byte("key"), []byte(db))
			require.NoError(t, err)

			entry, err := client.VerifiedGet(ctx, []byte("key"))
			require.NoError(t, err)
			require.Equal(t, []byte(db), entry.Value)
		}
	}
}

func TestHashAlgorithmMismatchWithHeldState(t *testing.T) {
	bs := setupHashAlgorithmServer(t)
	createHashAlgorithmDatabase(t, bs, "db256", digest.SHA256)
	createHashAlgorithmDatabase(t, bs, "db512", digest.SHA512)

	ctx := context.Background()
	stateDir := t.TempDir()

	client512 := openHashAlgorithmClient(t, bs, stateDir, "db512")

	_, err := client512.VerifiedSet(ctx, []byte("key"), []byte("value"))
	require.NoError(t, err)

	// the client now holds a sha512 state for db256, whose server responses carry sha256 digests
	stateCache := cache.NewFileCache(stateDir)
	serverUUID := bs.Server.Srv.UUID.String()
	require.NoError(t, stateCache.Lock(serverUUID))

	state, err := stateCache.Get(serverUUID, "db512")
	require.NoError(t, err)

	state.Db = "db256"
	require.NoError(t, stateCache.Set(serverUUID, "db256", state))
	require.NoError(t, stateCache.Unlock())

	client256 := openHashAlgorithmClient(t, bs, stateDir, "db256")

	hdr, err := client256.Set(ctx, []byte("key"), []byte("value"))
	require.NoError(t, err)

	_, err = client256.VerifiedSet(ctx, []byte("key"), []byte("value"))
	require.ErrorIs(t, err, schema.ErrHashAlgorithmMismatch)

	_, err = client256.VerifiedGet(ctx, []byte("key"))
	require.ErrorIs(t, err, schema.ErrHashAlgorithmMismatch)

	_, err = client256.VerifiedTxByID(ctx, hdr.Id)
	require.ErrorIs(t, err, schema.ErrHashAlgorithmMismatch)
}

func TestHashAlgorithmSHA512WithMLDSASignature(t *testing.T) {
	bs := servertest.NewBufconnServer(server.
		DefaultOptions().
		WithDir(filepath.Join(t.TempDir(), "data")).
		WithAuth(true).
		WithSigningKey("./../../test/signer/mldsa87.key"))
	bs.Start()
	t.Cleanup(func() { bs.Stop() })

	ctx := context.Background()
	client := bs.NewClient(ic.DefaultOptions().WithDir(t.TempDir()).WithServerSigningPubKey("./../../test/signer/mldsa87.pub"))

	err := client.OpenSession(ctx, []byte(auth.SysAdminUsername), []byte(auth.SysAdminPassword), "defaultdb")
	require.NoError(t, err)
	t.Cleanup(func() { client.CloseSession(context.Background()) })

	_, err = client.CreateDatabaseV2(ctx, "db512", &schema.DatabaseNullableSettings{
		HashAlgorithm: &schema.NullableString{Value: digest.SHA512.String()},
	})
	require.NoError(t, err)

	_, err = client.UseDatabase(ctx, &schema.Database{DatabaseName: "db512"})
	require.NoError(t, err)

	_, err = client.VerifiedSet(ctx, []byte("key"), []byte("value"))
	require.NoError(t, err)

	entry, err := client.VerifiedGet(ctx, []byte("key"))
	require.NoError(t, err)
	require.Equal(t, []byte("value"), entry.Value)

	state, err := client.CurrentState(ctx)
	require.NoError(t, err)
	require.Len(t, state.TxHash, digest.SHA512.Size())

	pk, err := signer.ParsePublicKeyFile("./../../test/signer/mldsa87.pub")
	require.NoError(t, err)
	require.NoError(t, state.CheckSignature(pk))

	state.TxHash[0] ^= 1
	require.ErrorIs(t, state.CheckSignature(pk), signer.ErrKeyCannotBeVerified)
}

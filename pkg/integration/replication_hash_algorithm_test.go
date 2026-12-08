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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/logger"
	"github.com/codenotary/immudb/embedded/store"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/auth"
	ic "github.com/codenotary/immudb/pkg/client"
	"github.com/codenotary/immudb/pkg/database"
	"github.com/codenotary/immudb/pkg/replication"
	"github.com/codenotary/immudb/pkg/server"
	"github.com/codenotary/immudb/pkg/server/servertest"
	"github.com/rs/xid"
	"github.com/stretchr/testify/require"
)

// startHashAlgorithmReplication replicates primarydb of a sha512 primary into a replica database using replicaAlg.
func startHashAlgorithmReplication(t *testing.T, sync bool, replicaAlg digest.Algorithm) (ic.ImmuClient, database.DB, *replication.TxReplicator) {
	bs := servertest.NewBufconnServer(server.
		DefaultOptions().
		WithDir(filepath.Join(t.TempDir(), "data")).
		WithAuth(true).
		WithSigningKey("./../../test/signer/ec1.key").
		WithHashAlgorithm(digest.SHA512))

	bs.Start()
	t.Cleanup(func() { bs.Stop() })

	admin := openHashAlgorithmClient(t, bs, t.TempDir(), "defaultdb")

	replicationSettings := &schema.ReplicationNullableSettings{SyncReplication: &schema.NullableBool{Value: sync}}
	if sync {
		replicationSettings.SyncAcks = &schema.NullableUint32{Value: 1}
	}

	_, err := admin.CreateDatabaseV2(context.Background(), "primarydb", &schema.DatabaseNullableSettings{
		ReplicationSettings: replicationSettings,
	})
	require.NoError(t, err)

	log := logger.NewSimpleLogger("replica", os.Stderr)

	replica, err := database.NewDB("replicadb", nil, database.DefaultOptions().
		AsReplica(true).
		WithSyncReplication(sync).
		WithDBRootPath(t.TempDir()).
		WithStoreOptions(store.DefaultOptions().WithHashAlgorithm(replicaAlg)), log)
	require.NoError(t, err)
	t.Cleanup(func() { replica.Close() })

	clientDir := t.TempDir()

	replicator, err := replication.NewTxReplicator(xid.New(), replica, replication.DefaultOptions().
		WithPrimaryDatabase("primarydb").
		WithPrimaryUsername(auth.SysAdminUsername).
		WithPrimaryPassword(auth.SysAdminPassword).
		WithClientFactoryFunc(func(string, int) ic.ImmuClient {
			return bs.NewClient(ic.DefaultOptions().WithDir(clientDir))
		}), log)
	require.NoError(t, err)

	require.NoError(t, replicator.Start())
	t.Cleanup(func() { replicator.Stop() })

	return openHashAlgorithmClient(t, bs, t.TempDir(), "primarydb"), replica, replicator
}

func TestReplicationHashAlgorithm(t *testing.T) {
	for _, sync := range []bool{false, true} {
		t.Run(fmt.Sprintf("sync=%v", sync), func(t *testing.T) {
			primary, replica, _ := startHashAlgorithmReplication(t, sync, digest.SHA512)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			var hdr *schema.TxHeader
			for i := 0; i < 3; i++ {
				var err error
				hdr, err = primary.VerifiedSet(ctx, []byte(fmt.Sprintf("key%d", i)), []byte("value"))
				require.NoError(t, err)
			}

			require.Eventually(t, func() bool {
				state, err := replica.CurrentState()
				return err == nil && state.TxId == hdr.Id
			}, 30*time.Second, 10*time.Millisecond)

			primaryState, err := primary.CurrentState(ctx)
			require.NoError(t, err)

			replicaState, err := replica.CurrentState()
			require.NoError(t, err)
			require.Equal(t, primaryState.TxHash, replicaState.TxHash)
		})
	}
}

func TestReplicationHashAlgorithmMismatch(t *testing.T) {
	for _, sync := range []bool{false, true} {
		t.Run(fmt.Sprintf("sync=%v", sync), func(t *testing.T) {
			_, replica, replicator := startHashAlgorithmReplication(t, sync, digest.SHA256)

			require.Eventually(t, func() bool {
				return errors.Is(replicator.Error(), replication.ErrHashAlgorithmMismatch)
			}, 30*time.Second, 10*time.Millisecond)

			state, err := replica.CurrentState()
			require.NoError(t, err)
			require.Zero(t, state.TxId)
		})
	}
}

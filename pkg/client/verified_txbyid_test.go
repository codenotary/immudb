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

package client_test

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/codenotary/immudb/embedded/store"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/client"
	"github.com/codenotary/immudb/pkg/server"
	"github.com/codenotary/immudb/pkg/server/servertest"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestVerifiedTxByIDRejectsForgedTx(t *testing.T) {
	forgedHV := sha256.Sum256([]byte("forged-value"))

	tests := []struct {
		name   string
		tamper func(tx *schema.Tx)
	}{
		{
			name: "forged entry key and value hash",
			tamper: func(tx *schema.Tx) {
				tx.Entries[0].Key = append([]byte{0}, "fake-key"...)
				tx.Entries[0].HValue = forgedHV[:]
			},
		},
		{
			name: "forged entry with matching header Eh",
			tamper: func(tx *schema.Tx) {
				tx.Entries[0].Key = append([]byte{0}, "fake-key"...)
				tx.Header.EH = forgedHV[:]
			},
		},
		{
			name: "injected entry",
			tamper: func(tx *schema.Tx) {
				tx.Entries = append(tx.Entries, &schema.TxEntry{Key: append([]byte{0}, "injected-key"...), HValue: forgedHV[:], VLen: 12})
				tx.Header.Nentries = int32(len(tx.Entries))
			},
		},
		{
			name: "forged timestamp",
			tamper: func(tx *schema.Tx) {
				tx.Header.Ts = 946684800
			},
		},
		{
			name: "entry count larger than entries",
			tamper: func(tx *schema.Tx) {
				tx.Header.Nentries = 5
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bs := servertest.NewBufconnServer(server.DefaultOptions().WithDir(t.TempDir()))
			require.NoError(t, bs.Start())
			defer bs.Stop()

			tampering := false
			mitm := func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, inv grpc.UnaryInvoker, o ...grpc.CallOption) error {
				err := inv(ctx, method, req, reply, cc, o...)
				if r, ok := reply.(*schema.VerifiableTx); ok && err == nil && tampering &&
					method == "/immudb.schema.ImmuService/VerifiableTxById" && r.Tx.Header.Id == 1 {
					tt.tamper(r.Tx)
				}
				return err
			}

			c := client.NewClient().WithOptions(client.DefaultOptions().WithDir(t.TempDir()).WithDialOptions([]grpc.DialOption{
				grpc.WithContextDialer(bs.Dialer),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithChainUnaryInterceptor(mitm),
			}))
			ctx := context.Background()
			require.NoError(t, c.OpenSession(ctx, []byte("immudb"), []byte("immudb"), "defaultdb"))
			defer c.CloseSession(ctx)

			hdr, err := c.VerifiedSet(ctx, []byte("real-key"), []byte("real-value"))
			require.NoError(t, err)
			_, err = c.VerifiedSet(ctx, []byte("other"), []byte("x"))
			require.NoError(t, err)

			honest, err := c.VerifiedTxByID(ctx, hdr.Id)
			require.NoError(t, err)
			require.Equal(t, "real-key", string(honest.Entries[0].Key))

			tampering = true

			_, err = c.VerifiedTxByID(ctx, hdr.Id)
			require.ErrorIs(t, err, store.ErrCorruptedData)
		})
	}
}

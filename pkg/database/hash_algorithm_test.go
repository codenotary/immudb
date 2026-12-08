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

package database

import (
	"context"
	"os"
	"testing"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/logger"
	"github.com/codenotary/immudb/embedded/store"
	"github.com/codenotary/immudb/pkg/api/protomodel"
	"github.com/codenotary/immudb/pkg/api/schema"
	"github.com/codenotary/immudb/pkg/verification"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestVerifyDocumentHashAlgorithm(t *testing.T) {
	for _, alg := range []digest.Algorithm{digest.SHA384, digest.SHA512} {
		t.Run(alg.String(), func(t *testing.T) {
			ctx := context.Background()

			options := DefaultOptions().
				WithDBRootPath(t.TempDir()).
				WithStoreOptions(store.DefaultOptions().WithHashAlgorithm(alg))

			d, err := NewDB("doc_test_db", nil, options, logger.NewSimpleLogger("immudb ", os.Stderr))
			require.NoError(t, err)
			defer d.Close()

			_, err = d.CreateCollection(ctx, "admin", &protomodel.CreateCollectionRequest{
				Name:   "c1",
				Fields: []*protomodel.Field{{Name: "pincode", Type: protomodel.FieldType_INTEGER}},
			})
			require.NoError(t, err)

			res, err := d.InsertDocuments(ctx, "admin", &protomodel.InsertDocumentsRequest{
				CollectionName: "c1",
				Documents:      []*structpb.Struct{{Fields: map[string]*structpb.Value{"pincode": structpb.NewNumberValue(123)}}},
			})
			require.NoError(t, err)

			reader, err := d.SearchDocuments(ctx, &protomodel.Query{CollectionName: "c1"}, 0)
			require.NoError(t, err)
			defer reader.Close()

			revision, err := reader.Read(ctx)
			require.NoError(t, err)

			proof, err := d.ProofDocument(ctx, &protomodel.ProofDocumentRequest{CollectionName: "c1", DocumentId: res.DocumentIds[0]})
			require.NoError(t, err)

			state, err := verification.VerifyDocument(ctx, proof, revision.Document, nil, nil)
			require.NoError(t, err)
			require.Len(t, state.TxHash, alg.Size())

			_, err = verification.VerifyDocument(ctx, proof, revision.Document, state, nil)
			require.NoError(t, err)

			sha256State := &schema.ImmutableState{Db: state.Db, TxId: state.TxId, TxHash: make([]byte, digest.SHA256.Size())}
			_, err = verification.VerifyDocument(ctx, proof, revision.Document, sha256State, nil)
			require.ErrorIs(t, err, schema.ErrHashAlgorithmMismatch)
		})
	}
}

func TestReplicaAlhHashAlgorithm(t *testing.T) {
	options := DefaultOptions().
		WithDBRootPath(t.TempDir()).
		WithStoreOptions(store.DefaultOptions().WithHashAlgorithm(digest.SHA512))

	d, err := NewDB("db", nil, options, logger.NewSimpleLogger("immudb ", os.Stderr))
	require.NoError(t, err)
	defer d.Close()

	for _, tc := range []struct {
		name        string
		alh         []byte
		expectedErr error
	}{
		{name: "same algorithm", alh: make([]byte, 64)},
		{name: "sha256 replica", alh: make([]byte, 32), expectedErr: ErrHashAlgorithmMismatch},
		{name: "sha384 replica", alh: make([]byte, 48), expectedErr: ErrHashAlgorithmMismatch},
		{name: "invalid length", alh: make([]byte, 20), expectedErr: digest.ErrUnknownAlgorithm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := d.(*db).replicaAlh(tc.alh)
			require.ErrorIs(t, err, tc.expectedErr)
		})
	}
}

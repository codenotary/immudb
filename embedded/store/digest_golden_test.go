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

package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/codenotary/immudb/embedded/ahtree"
	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/htree"
	"github.com/stretchr/testify/require"
)

const (
	goldenAlh       = "4bdf12883d6c3a8c0cf2c3c9db7c0ba86bc9a2a92b20771a31b26fd5835007b7"
	goldenTxLog     = "32076aa91d46e5b46e0d7b0ad3d9a8d376c9a730220cdf3f73a324623e841850"
	goldenCommitLog = "1f15f7ae180950f403e7d2477de0366e586511767baf8d2c9a12239491a6ebab"
	goldenAHT       = "857a8fc51ba91ce9cb460c5248740ad754a809bdb0abd86f269462107834de9d"
	goldenHTreeRoot = "bee2275db16667589a4515f63e0d053a2fa602c1d9f9703e98920a5bdad59baf"
	goldenAHTRoot   = "377e77a209cf8a7fa703a86b26391048e2d83e864adb1ff52aa5332cf91fe593"
)

func goldenHex(d digest.Digest) string {
	return hex.EncodeToString(d.Bytes())
}

func goldenDirDigest(t *testing.T, dir string) string {
	var files []string
	err := filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			files = append(files, p)
		}
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, files)
	sort.Strings(files)

	h := sha256.New()
	for _, f := range files {
		b, err := os.ReadFile(f)
		require.NoError(t, err)
		// skip the appendable header: its metadata is a map serialised in random order
		require.GreaterOrEqual(t, len(b), 4)
		hLen := 4 + int(binary.BigEndian.Uint32(b))
		require.GreaterOrEqual(t, len(b), hLen)
		h.Write(b[hLen:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func TestDigestGoldenStore(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	now := time.Unix(1700000000, 0).UTC()

	opts := DefaultOptions().WithTimeFunc(func() time.Time { return now })

	st, err := Open(dir, opts)
	require.NoError(t, err)

	var hdrs []*TxHeader

	for i := 0; i < 5; i++ {
		tx, err := st.NewWriteOnlyTx(ctx)
		require.NoError(t, err)
		for j := 0; j < 4; j++ {
			err = tx.Set([]byte(fmt.Sprintf("key-%d-%d", i, j)), nil, []byte(fmt.Sprintf("value-%d-%d", i, j)))
			require.NoError(t, err)
		}
		hdr, err := tx.Commit(ctx)
		require.NoError(t, err)
		hdrs = append(hdrs, hdr)
	}

	md := NewKVMetadata()
	require.NoError(t, md.ExpiresAt(now.Add(time.Hour)))
	require.NoError(t, md.AsNonIndexable(true))

	tx, err := st.NewTx(ctx, DefaultTxOptions())
	require.NoError(t, err)
	require.NoError(t, tx.Set([]byte("key-md"), md, []byte("value-md")))
	require.NoError(t, tx.Delete(ctx, []byte("key-0-0")))
	hdr, err := tx.Commit(ctx)
	require.NoError(t, err)
	hdrs = append(hdrs, hdr)

	txmd := NewTxMetadata()
	require.NoError(t, txmd.WithExtra([]byte("extra")))
	tx, err = st.NewWriteOnlyTx(ctx)
	require.NoError(t, err)
	tx.WithMetadata(txmd)
	require.NoError(t, tx.Set([]byte("key-txmd"), nil, []byte("value-txmd")))
	hdr, err = tx.Commit(ctx)
	require.NoError(t, err)
	hdrs = append(hdrs, hdr)

	first, last := hdrs[1], hdrs[len(hdrs)-1]

	proof, err := st.DualProof(first, last)
	require.NoError(t, err)
	require.True(t, VerifyDualProof(proof, first.ID, last.ID, first.Alh(), last.Alh()))

	txHolder := NewTx(st.MaxTxEntries(), st.MaxKeyLen(), st.HashAlgorithm())
	require.NoError(t, st.ReadTx(hdrs[2].ID, false, txHolder))

	key := []byte("key-2-1")
	entry, err := txHolder.EntryOf(key)
	require.NoError(t, err)
	iproof, err := txHolder.Proof(key)
	require.NoError(t, err)
	entryDigest, err := EntrySpecDigestFor(txHolder.header.Version, digest.SHA256)
	require.NoError(t, err)
	value, err := st.ReadValue(entry)
	require.NoError(t, err)
	spec := &EntrySpec{Key: key, Metadata: entry.Metadata(), Value: value}
	require.True(t, htree.VerifyInclusion(iproof, entryDigest(spec), txHolder.header.Eh))

	_, alh := st.CommittedAlh()

	require.NoError(t, st.Close())

	require.Equal(t, goldenAlh, goldenHex(alh))
	require.Equal(t, goldenTxLog, goldenDirDigest(t, filepath.Join(dir, "tx")))
	require.Equal(t, goldenCommitLog, goldenDirDigest(t, filepath.Join(dir, "commit")))
	require.Equal(t, goldenAHT, goldenDirDigest(t, filepath.Join(dir, ahtDirname)))
}

func TestDigestGoldenHTree(t *testing.T) {
	const n = 7

	digests := make([]digest.Digest, n)
	for i := range digests {
		digests[i] = digest.SHA256.Sum([]byte{byte(i)})
	}

	tree, err := htree.New(n, digest.SHA256)
	require.NoError(t, err)
	require.NoError(t, tree.BuildWith(digests))

	require.Equal(t, goldenHTreeRoot, goldenHex(tree.Root()))
}

func TestDigestGoldenAHTree(t *testing.T) {
	tree, err := ahtree.Open(t.TempDir(), ahtree.DefaultOptions())
	require.NoError(t, err)
	defer tree.Close()

	for i := 0; i < 37; i++ {
		_, _, err := tree.Append([]byte(fmt.Sprintf("data-%d", i)))
		require.NoError(t, err)
	}

	_, root, err := tree.Root()
	require.NoError(t, err)

	require.Equal(t, goldenAHTRoot, goldenHex(root))
}

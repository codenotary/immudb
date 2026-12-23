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

package htree

import (
	"encoding/binary"
	"testing"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/stretchr/testify/require"
)

func TestHTree(t *testing.T) {
	for _, alg := range []digest.Algorithm{digest.SHA256, digest.SHA384, digest.SHA512} {
		t.Run(alg.String(), func(t *testing.T) { testHTree(t, alg) })
	}
}

func testHTree(t *testing.T, alg digest.Algorithm) {
	const maxWidth = 1000

	tree, err := New(0, alg)
	require.NoError(t, err)

	err = tree.BuildWith([]digest.Digest{alg.Sum(nil)})
	require.ErrorIs(t, err, ErrMaxWidthExceeded)

	err = tree.BuildWith(nil)
	require.NoError(t, err)
	require.Equal(t, alg.Sum(nil), tree.Root())

	tree, err = New(maxWidth, alg)
	require.NoError(t, err)

	digests := make([]digest.Digest, maxWidth)

	for i := 0; i < len(digests); i++ {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(i))
		digests[i] = alg.Sum(b[:])
	}

	err = tree.BuildWith(digests)
	require.NoError(t, err)

	root := tree.Root()

	for i := 0; i < len(digests); i++ {
		proof, err := tree.InclusionProof(i)
		require.NoError(t, err)
		require.NotNil(t, proof)

		verifies := VerifyInclusion(proof, digests[i], root)
		require.True(t, verifies)

		verifies = VerifyInclusion(proof, alg.Sum(digests[i].Bytes()), root)
		require.False(t, verifies)

		verifies = VerifyInclusion(proof, digests[i], alg.Sum(root.Bytes()))
		require.False(t, verifies)

		proof.Terms = nil
		verifies = VerifyInclusion(proof, digests[i], root)
		require.False(t, verifies)

		verifies = VerifyInclusion(nil, digests[i], root)
		require.False(t, verifies)
	}

	err = tree.BuildWith(nil)
	require.NoError(t, err)
	require.Equal(t, alg.Sum(nil), tree.Root())

	err = tree.BuildWith(make([]digest.Digest, maxWidth+1))
	require.ErrorIs(t, err, ErrMaxWidthExceeded)

	_, err = tree.InclusionProof(maxWidth)
	require.ErrorIs(t, err, ErrIllegalArguments)
}

func TestHTreeAlgorithmMismatch(t *testing.T) {
	_, err := New(1, digest.Algorithm(99))
	require.ErrorIs(t, err, ErrIllegalArguments)

	tree, err := New(2, digest.SHA512)
	require.NoError(t, err)

	err = tree.BuildWith([]digest.Digest{digest.SHA256.Sum(nil)})
	require.ErrorIs(t, err, ErrIllegalArguments)

	leaves := []digest.Digest{digest.SHA512.Sum([]byte{1}), digest.SHA512.Sum([]byte{2})}
	require.NoError(t, tree.BuildWith(leaves))

	proof, err := tree.InclusionProof(0)
	require.NoError(t, err)
	require.True(t, VerifyInclusion(proof, leaves[0], tree.Root()))

	sha256Leaf := digest.SHA256.Sum([]byte{1})
	require.False(t, VerifyInclusion(proof, sha256Leaf, tree.Root()))

	proof.Terms[0] = digest.SHA256.Sum([]byte{2})
	require.False(t, VerifyInclusion(proof, leaves[0], tree.Root()))
}

func benchLeaves(alg digest.Algorithm, n int) []digest.Digest {
	leaves := make([]digest.Digest, n)
	for i := range leaves {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(i))
		leaves[i] = alg.Sum(b[:])
	}
	return leaves
}

func BenchmarkBuildWith(b *testing.B) {
	for _, alg := range []digest.Algorithm{digest.SHA256, digest.SHA512} {
		b.Run(alg.String(), func(b *testing.B) {
			leaves := benchLeaves(alg, 1024)
			tree, err := New(len(leaves), alg)
			require.NoError(b, err)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				require.NoError(b, tree.BuildWith(leaves))
			}
		})
	}
}

func BenchmarkVerifyInclusion(b *testing.B) {
	for _, alg := range []digest.Algorithm{digest.SHA256, digest.SHA512} {
		b.Run(alg.String(), func(b *testing.B) {
			leaves := benchLeaves(alg, 1024)
			tree, err := New(len(leaves), alg)
			require.NoError(b, err)
			require.NoError(b, tree.BuildWith(leaves))

			proof, err := tree.InclusionProof(517)
			require.NoError(b, err)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !VerifyInclusion(proof, leaves[517], tree.Root()) {
					b.Fatal("inclusion proof did not verify")
				}
			}
		})
	}
}

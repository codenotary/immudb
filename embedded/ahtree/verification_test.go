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

package ahtree

import (
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVerificationEdgeCases(t *testing.T) {
	require.False(t, VerifyInclusion(nil, 1, 10, sha256.Sum256(nil), sha256.Sum256(nil)))
	require.False(t, VerifyInclusion(nil, 10, 1, sha256.Sum256(nil), sha256.Sum256(nil)))

	require.False(t, VerifyConsistency(nil, 1, 10, sha256.Sum256(nil), sha256.Sum256(nil)))
	require.False(t, VerifyConsistency(nil, 10, 1, sha256.Sum256(nil), sha256.Sum256(nil)))
}

func TestProofsRequireExactLength(t *testing.T) {
	const n = 70

	tree, err := Open(t.TempDir(), DefaultOptions())
	require.NoError(t, err)
	defer tree.Close()

	var leaves, roots [n + 1][sha256.Size]byte

	for i := uint64(1); i <= n; i++ {
		_, _, err = tree.Append([]byte{byte(i)})
		require.NoError(t, err)
		leaves[i] = sha256.Sum256([]byte{LeafPrefix, byte(i)})

		_, roots[i], err = tree.Root()
		require.NoError(t, err)
	}

	extra := sha256.Sum256([]byte("extra"))

	for j := uint64(1); j <= n; j++ {
		for i := uint64(1); i <= j; i++ {
			iproof, err := tree.InclusionProof(i, j)
			require.NoError(t, err)
			require.True(t, VerifyInclusion(iproof, i, j, leaves[i], roots[j]))

			long := append(iproof[:len(iproof):len(iproof)], extra)
			require.False(t, VerifyInclusion(long, i, j, leaves[i], EvalInclusion(long, i, j, leaves[i])))

			if len(iproof) > 0 {
				short := iproof[:len(iproof)-1]
				require.False(t, VerifyInclusion(short, i, j, leaves[i], EvalInclusion(short, i, j, leaves[i])))
			}

			cproof, err := tree.ConsistencyProof(i, j)
			require.NoError(t, err)
			require.True(t, VerifyConsistency(cproof, i, j, roots[i], roots[j]))

			if i < j {
				long = append(cproof[:len(cproof):len(cproof)], extra)
				iRoot, jRoot := EvalConsistency(long, i, j)
				require.False(t, VerifyConsistency(long, i, j, iRoot, jRoot))
			}
		}

		lproof, err := tree.InclusionProof(j, j)
		require.NoError(t, err)
		require.True(t, VerifyLastInclusion(lproof, j, leaves[j], roots[j]))

		long := append(lproof[:len(lproof):len(lproof)], extra)
		require.False(t, VerifyLastInclusion(long, j, leaves[j], EvalLastInclusion(long, j, leaves[j])))
	}
}

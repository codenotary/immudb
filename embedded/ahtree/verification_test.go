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
	"testing"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/stretchr/testify/require"
)

func TestVerificationEdgeCases(t *testing.T) {
	require.False(t, VerifyInclusion(nil, 1, 10, digest.SHA256.Sum(nil), digest.SHA256.Sum(nil)))
	require.False(t, VerifyInclusion(nil, 10, 1, digest.SHA256.Sum(nil), digest.SHA256.Sum(nil)))

	require.False(t, VerifyConsistency(nil, 1, 10, digest.SHA256.Sum(nil), digest.SHA256.Sum(nil)))
	require.False(t, VerifyConsistency(nil, 10, 1, digest.SHA256.Sum(nil), digest.SHA256.Sum(nil)))
}

func TestVerificationAlgorithmMismatch(t *testing.T) {
	tree, err := Open(t.TempDir(), DefaultOptions().WithHashAlgorithm(digest.SHA512))
	require.NoError(t, err)
	defer tree.Close()

	for i := 0; i < 5; i++ {
		_, _, err = tree.Append([]byte{byte(i)})
		require.NoError(t, err)
	}

	leaf := digest.SHA512.Sum([]byte{LeafPrefix, 1})
	root3, err := tree.RootAt(3)
	require.NoError(t, err)
	root5, err := tree.RootAt(5)
	require.NoError(t, err)

	iproof, err := tree.InclusionProof(2, 5)
	require.NoError(t, err)
	require.True(t, VerifyInclusion(iproof, 2, 5, leaf, root5))

	cproof, err := tree.ConsistencyProof(3, 5)
	require.NoError(t, err)
	require.True(t, VerifyConsistency(cproof, 3, 5, root3, root5))

	lproof, err := tree.InclusionProof(2, 2)
	require.NoError(t, err)
	root2, err := tree.RootAt(2)
	require.NoError(t, err)
	require.True(t, VerifyLastInclusion(lproof, 2, leaf, root2))

	sha256Leaf := digest.SHA256.Sum([]byte{LeafPrefix, 1})
	require.False(t, VerifyInclusion(iproof, 2, 5, sha256Leaf, root5))
	require.False(t, VerifyLastInclusion(lproof, 2, sha256Leaf, root2))
	require.False(t, VerifyConsistency(cproof, 3, 5, digest.SHA256.Sum(nil), root5))

	badTerm := append([]digest.Digest{}, iproof...)
	badTerm[0] = digest.SHA256.Sum(nil)
	require.False(t, VerifyInclusion(badTerm, 2, 5, leaf, root5))

	badTerm = append([]digest.Digest{}, cproof...)
	badTerm[len(badTerm)-1] = digest.SHA256.Sum(nil)
	require.False(t, VerifyConsistency(badTerm, 3, 5, root3, root5))
}

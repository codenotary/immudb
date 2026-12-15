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
	"github.com/codenotary/immudb/embedded/digest"
)

func VerifyInclusion(iproof []digest.Digest, i, j uint64, iLeaf, jRoot digest.Digest) bool {
	if i > j || i == 0 || (i < j && len(iproof) == 0) {
		return false
	}

	if iLeaf.Algorithm() != jRoot.Algorithm() || !allOf(jRoot.Algorithm(), iproof) {
		return false
	}

	ciRoot := EvalInclusion(iproof, i, j, iLeaf)

	return jRoot == ciRoot
}

// EvalInclusion hashes with iLeaf's algorithm; callers must check iproof uses the same one.
func EvalInclusion(iproof []digest.Digest, i, j uint64, iLeaf digest.Digest) digest.Digest {
	i1 := i - 1
	j1 := j - 1

	ciRoot := iLeaf

	for k := range iproof {
		if i1%2 == 0 && i1 != j1 {
			nodeHash(&ciRoot, &ciRoot, &iproof[k])
		} else {
			nodeHash(&ciRoot, &iproof[k], &ciRoot)
		}

		i1 >>= 1
		j1 >>= 1
	}

	return ciRoot
}

func VerifyConsistency(cproof []digest.Digest, i, j uint64, iRoot, jRoot digest.Digest) bool {
	if i > j || i == 0 || (i < j && len(cproof) == 0) {
		return false
	}

	if iRoot.Algorithm() != jRoot.Algorithm() || !allOf(jRoot.Algorithm(), cproof) {
		return false
	}

	if i == j && len(cproof) == 0 {
		return iRoot == jRoot
	}

	ciRoot, cjRoot := EvalConsistency(cproof, i, j)

	return iRoot == ciRoot && jRoot == cjRoot
}

// EvalConsistency hashes with cproof[0]'s algorithm; callers must check the rest uses the same one.
func EvalConsistency(cproof []digest.Digest, i, j uint64) (digest.Digest, digest.Digest) {
	fn := i - 1
	sn := j - 1

	for fn%2 == 1 {
		fn >>= 1
		sn >>= 1
	}

	ciRoot, cjRoot := cproof[0], cproof[0]

	for k := range cproof[1:] {
		h := &cproof[1+k]
		if fn%2 == 1 || fn == sn {
			nodeHash(&ciRoot, h, &ciRoot)
			nodeHash(&cjRoot, h, &cjRoot)

			for fn%2 == 0 && fn != 0 {
				fn >>= 1
				sn >>= 1
			}
		} else {
			nodeHash(&cjRoot, &cjRoot, h)
		}
		fn >>= 1
		sn >>= 1
	}

	return ciRoot, cjRoot
}

func VerifyLastInclusion(iproof []digest.Digest, i uint64, leaf, root digest.Digest) bool {
	if i == 0 {
		return false
	}

	if leaf.Algorithm() != root.Algorithm() || !allOf(root.Algorithm(), iproof) {
		return false
	}

	return root == EvalLastInclusion(iproof, i, leaf)
}

// EvalLastInclusion hashes with leaf's algorithm; callers must check iproof uses the same one.
func EvalLastInclusion(iproof []digest.Digest, i uint64, leaf digest.Digest) digest.Digest {
	root := leaf

	for k := range iproof {
		nodeHash(&root, &iproof[k], &root)
	}

	return root
}

func allOf(alg digest.Algorithm, ds []digest.Digest) bool {
	for _, d := range ds {
		if d.Algorithm() != alg {
			return false
		}
	}
	return true
}

// nodeHash hashes with l's algorithm.
func nodeHash(dst, l, r *digest.Digest) {
	var b [1 + 2*digest.MaxSize]byte
	b[0] = NodePrefix
	n := l.CopyTo(b[1:])
	n += r.CopyTo(b[1+n:])
	l.Algorithm().SumInto(dst, b[:1+n])
}

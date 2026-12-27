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
	"errors"
	"math/bits"

	"github.com/codenotary/immudb/embedded/digest"
)

var ErrMaxWidthExceeded = errors.New("htree: max width exceeded")
var ErrIllegalArguments = errors.New("htree: illegal arguments")
var ErrIllegalState = errors.New("htree: illegal state")

const LeafPrefix = byte(0)
const NodePrefix = byte(1)

type HTree struct {
	alg      digest.Algorithm
	levels   [][]digest.Digest
	maxWidth int
	width    int
	root     digest.Digest
}

type InclusionProof struct {
	Leaf  int
	Width int
	Terms []digest.Digest
}

func New(maxWidth int, alg digest.Algorithm) (*HTree, error) {
	if alg.Size() == 0 {
		return nil, ErrIllegalArguments
	}

	var levels [][]digest.Digest

	if maxWidth > 0 {
		lw := 1
		for lw < maxWidth {
			lw = lw << 1
		}

		height := bits.Len64(uint64(maxWidth-1)) + 1

		levels = make([][]digest.Digest, height)
		for l := 0; l < height; l++ {
			levels[l] = make([]digest.Digest, lw>>l)
		}
	}

	return &HTree{
		alg:      alg,
		levels:   levels,
		maxWidth: maxWidth,
	}, nil
}

func (t *HTree) BuildWith(digests []digest.Digest) error {
	if len(digests) > t.maxWidth {
		return ErrMaxWidthExceeded
	}

	if len(digests) == 0 {
		t.width = 0
		t.root = t.alg.Sum(nil)
		return nil
	}

	for i := range digests {
		if digests[i].Algorithm() != t.alg {
			return ErrIllegalArguments
		}
		leafHash(&t.levels[0][i], &digests[i])
	}

	l := 0
	w := len(digests)

	for w > 1 {
		wn := 0

		for i := 0; i+1 < w; i += 2 {
			nodeHash(&t.levels[l+1][wn], &t.levels[l][i], &t.levels[l][i+1])
			wn++
		}

		if w%2 == 1 {
			t.levels[l+1][wn] = t.levels[l][w-1]
			wn++
		}

		l++
		w = wn
	}

	t.width = len(digests)
	t.root = t.levels[l][0]

	return nil
}

func (t *HTree) Root() digest.Digest {
	return t.root
}

// InclusionProof returns the shortest list of additional nodes required to compute the root
// It's an adaption from the algorithm for proof construction at github.com/codenotary/merkletree
func (t *HTree) InclusionProof(i int) (proof *InclusionProof, err error) {
	if i >= t.width {
		return nil, ErrIllegalArguments
	}

	m := i
	n := t.width

	var offset int
	var l int
	var r int

	proof = &InclusionProof{
		Leaf:  i,
		Width: t.width,
	}

	if t.width == 1 {
		return
	}

	for {
		d := bits.Len(uint(n - 1))
		k := 1 << (d - 1)
		if m < k {
			l, r = offset+k, offset+n-1
			n = k
		} else {
			l, r = offset, offset+k-1
			m = m - k
			n = n - k
			offset += k
		}

		layer := bits.Len(uint(r - l))
		index := l / (1 << layer)

		proof.Terms = append([]digest.Digest{t.levels[layer][index]}, proof.Terms...)

		if n < 1 || (n == 1 && m == 0) {
			return
		}
	}
}

func VerifyInclusion(proof *InclusionProof, d, root digest.Digest) bool {
	if proof == nil {
		return false
	}

	alg := root.Algorithm()
	if d.Algorithm() != alg {
		return false
	}

	var calcRoot digest.Digest
	leafHash(&calcRoot, &d)
	i := proof.Leaf
	r := proof.Width - 1

	for j := range proof.Terms {
		t := &proof.Terms[j]
		if t.Algorithm() != alg {
			return false
		}

		if i%2 == 0 && i != r {
			nodeHash(&calcRoot, &calcRoot, t)
		} else {
			nodeHash(&calcRoot, t, &calcRoot)
		}

		i /= 2
		r /= 2
	}

	return i == r && root == calcRoot
}

func leafHash(dst, d *digest.Digest) {
	var b [1 + digest.MaxSize]byte
	b[0] = LeafPrefix
	n := d.CopyTo(b[1:])
	d.Algorithm().SumInto(dst, b[:1+n])
}

func nodeHash(dst, l, r *digest.Digest) {
	var b [1 + 2*digest.MaxSize]byte
	b[0] = NodePrefix
	n := l.CopyTo(b[1:])
	n += r.CopyTo(b[1+n:])
	l.Algorithm().SumInto(dst, b[:1+n])
}

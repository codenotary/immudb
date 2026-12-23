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

// Package digest provides a fixed-capacity, algorithm-tagged hash value.
package digest

import (
	"crypto/sha256"
	"crypto/sha512"
	"errors"
	"fmt"
	"hash"
)

var (
	ErrUnknownAlgorithm = errors.New("digest: unknown hash algorithm")
	ErrInvalidLength    = errors.New("digest: invalid digest length")
)

// Algorithm identifies the hash function that produced a Digest.
type Algorithm uint8

const (
	SHA256 Algorithm = iota
	SHA384
	SHA512
)

// MaxSize is the largest digest size of any supported algorithm.
const MaxSize = sha512.Size

// Size returns the digest length in bytes, or 0 for an unknown algorithm.
func (a Algorithm) Size() int {
	switch a {
	case SHA256:
		return sha256.Size
	case SHA384:
		return sha512.Size384
	case SHA512:
		return sha512.Size
	}
	return 0
}

func (a Algorithm) String() string {
	switch a {
	case SHA256:
		return "sha256"
	case SHA384:
		return "sha384"
	case SHA512:
		return "sha512"
	}
	return fmt.Sprintf("unknown(%d)", uint8(a))
}

// Parse returns the algorithm with the given name.
func Parse(name string) (Algorithm, error) {
	for _, a := range []Algorithm{SHA256, SHA384, SHA512} {
		if a.String() == name {
			return a, nil
		}
	}
	return 0, fmt.Errorf("%w: %q", ErrUnknownAlgorithm, name)
}

// ForSize returns the algorithm producing digests of n bytes.
func ForSize(n int) (Algorithm, error) {
	for _, a := range []Algorithm{SHA256, SHA384, SHA512} {
		if a.Size() == n {
			return a, nil
		}
	}
	return 0, fmt.Errorf("%w: no algorithm with size %d", ErrUnknownAlgorithm, n)
}

// New returns a new streaming hash. It panics on an unknown algorithm.
func (a Algorithm) New() hash.Hash {
	switch a {
	case SHA256:
		return sha256.New()
	case SHA384:
		return sha512.New384()
	case SHA512:
		return sha512.New()
	}
	panic(ErrUnknownAlgorithm)
}

// Sum hashes data. It panics on an unknown algorithm.
func (a Algorithm) Sum(data []byte) Digest {
	var d Digest
	a.SumInto(&d, data)
	return d
}

// SumInto sets *d to the hash of data. It panics on an unknown algorithm.
func (a Algorithm) SumInto(d *Digest, data []byte) {
	switch a {
	case SHA256:
		*(*[sha256.Size]byte)(d.b[:]) = sha256.Sum256(data)
		clear(d.b[sha256.Size:])
	case SHA384:
		*(*[sha512.Size384]byte)(d.b[:]) = sha512.Sum384(data)
		clear(d.b[sha512.Size384:])
	case SHA512:
		d.b = sha512.Sum512(data)
	default:
		panic(ErrUnknownAlgorithm)
	}
	d.alg = a
}

// FromHash finishes h, which must have been created by a.New().
func (a Algorithm) FromHash(h hash.Hash) Digest {
	if h.Size() != a.Size() {
		panic(ErrInvalidLength)
	}
	d := Digest{alg: a}
	h.Sum(d.b[:0])
	return d
}

// Load reads a digest from the first Size() bytes of b. It panics if b is shorter.
func (a Algorithm) Load(b []byte) Digest {
	n := a.Size()
	if n == 0 {
		panic(ErrUnknownAlgorithm)
	}
	d := Digest{alg: a}
	copy(d.b[:], b[:n])
	return d
}

// Digest is a hash value tagged with its algorithm. It is comparable; the zero
// value is the all-zero SHA-256 digest.
type Digest struct {
	alg Algorithm
	b   [MaxSize]byte // bytes beyond alg.Size() are always zero
}

// FromBytes returns the digest held in b, which must be exactly a.Size() bytes.
func FromBytes(a Algorithm, b []byte) (Digest, error) {
	n := a.Size()
	if n == 0 {
		return Digest{}, ErrUnknownAlgorithm
	}
	if len(b) != n {
		return Digest{}, fmt.Errorf("%w: got %d bytes, %s needs %d", ErrInvalidLength, len(b), a, n)
	}
	d := Digest{alg: a}
	copy(d.b[:], b)
	return d, nil
}

func (d Digest) Algorithm() Algorithm {
	return d.alg
}

func (d Digest) Size() int {
	return d.alg.Size()
}

// Bytes returns a copy of the digest.
func (d Digest) Bytes() []byte {
	return d.AppendTo(nil)
}

// AppendTo appends the digest to dst.
func (d Digest) AppendTo(dst []byte) []byte {
	return append(dst, d.b[:d.alg.Size()]...)
}

// CopyTo writes the digest to dst and returns Size(). It panics if dst is shorter.
func (d Digest) CopyTo(dst []byte) int {
	n := d.alg.Size()
	return copy(dst[:n], d.b[:n])
}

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

package digest

import (
	"crypto/sha256"
	"crypto/sha512"
	"testing"

	"github.com/stretchr/testify/require"
)

var data = []byte("immudb")

func TestAlgorithms(t *testing.T) {
	s256 := sha256.Sum256(data)
	s384 := sha512.Sum384(data)
	s512 := sha512.Sum512(data)

	tests := []struct {
		alg  Algorithm
		name string
		size int
		sum  []byte
	}{
		{SHA256, "sha256", 32, s256[:]},
		{SHA384, "sha384", 48, s384[:]},
		{SHA512, "sha512", 64, s512[:]},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.size, tt.alg.Size())
			require.Equal(t, tt.name, tt.alg.String())

			parsed, err := Parse(tt.name)
			require.NoError(t, err)
			require.Equal(t, tt.alg, parsed)

			bySize, err := ForSize(tt.size)
			require.NoError(t, err)
			require.Equal(t, tt.alg, bySize)

			d := tt.alg.Sum(data)
			require.Equal(t, tt.alg, d.Algorithm())
			require.Equal(t, tt.size, d.Size())
			require.Equal(t, tt.sum, d.Bytes())

			h := tt.alg.New()
			h.Write(data)
			require.Equal(t, d, tt.alg.FromHash(h))

			fb, err := FromBytes(tt.alg, tt.sum)
			require.NoError(t, err)
			require.Equal(t, d, fb)
			require.Equal(t, d, tt.alg.Load(append(append([]byte{}, tt.sum...), 0xff)))

			dst := []byte{0xaa}
			require.Equal(t, append([]byte{0xaa}, tt.sum...), d.AppendTo(dst))

			buf := make([]byte, tt.size+1)
			require.Equal(t, tt.size, d.CopyTo(buf))
			require.Equal(t, tt.sum, buf[:tt.size])
			require.Zero(t, buf[tt.size])

			_, err = FromBytes(tt.alg, tt.sum[1:])
			require.ErrorIs(t, err, ErrInvalidLength)
			_, err = FromBytes(tt.alg, append(tt.sum, 0))
			require.ErrorIs(t, err, ErrInvalidLength)
		})
	}
}

func TestUnknownAlgorithm(t *testing.T) {
	bad := Algorithm(99)

	require.Zero(t, bad.Size())
	require.Equal(t, "unknown(99)", bad.String())

	_, err := Parse("md5")
	require.ErrorIs(t, err, ErrUnknownAlgorithm)

	_, err = ForSize(20)
	require.ErrorIs(t, err, ErrUnknownAlgorithm)

	_, err = FromBytes(bad, nil)
	require.ErrorIs(t, err, ErrUnknownAlgorithm)

	require.Panics(t, func() { bad.New() })
	require.Panics(t, func() { bad.Sum(data) })
	require.Panics(t, func() { bad.Load(make([]byte, MaxSize)) })
	require.Panics(t, func() { SHA256.FromHash(sha512.New()) })
	require.Panics(t, func() { SHA256.Load(make([]byte, 31)) })
}

func TestZeroDigest(t *testing.T) {
	zero, err := FromBytes(SHA256, make([]byte, sha256.Size))
	require.NoError(t, err)

	var d Digest
	require.Equal(t, zero, d)
	require.True(t, zero == d)
	require.Equal(t, SHA256, d.Algorithm())
	require.Equal(t, make([]byte, sha256.Size), d.Bytes())
}

func TestComparable(t *testing.T) {
	a := SHA256.Sum(data)
	b := SHA256.Sum(data)
	c := SHA256.Sum([]byte("other"))

	require.True(t, a == b)
	require.False(t, a == c)

	m := map[Digest]int{a: 1}
	require.Equal(t, 1, m[b])

	s256, err := FromBytes(SHA256, make([]byte, 32))
	require.NoError(t, err)
	s512, err := FromBytes(SHA512, make([]byte, 64))
	require.NoError(t, err)
	require.False(t, s256 == s512)
}

func TestBytesIsCopy(t *testing.T) {
	d := SHA256.Sum(data)
	b := d.Bytes()
	b[0] ^= 0xff
	require.Equal(t, SHA256.Sum(data), d)
}

func TestNoAlloc(t *testing.T) {
	buf := make([]byte, 0, MaxSize)
	h := SHA512.New()
	h.Write(data)

	allocs := testing.AllocsPerRun(100, func() {
		d := SHA256.Sum(data)
		d.CopyTo(buf[:MaxSize])
		_ = d.AppendTo(buf[:0])
		_ = SHA256.Load(buf[:MaxSize])
	})
	require.Zero(t, allocs)
}

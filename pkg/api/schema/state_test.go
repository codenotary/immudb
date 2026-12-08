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

package schema

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/codenotary/immudb/embedded/digest"
	"github.com/codenotary/immudb/embedded/store"
	"github.com/codenotary/immudb/pkg/signer"
	"github.com/stretchr/testify/require"
)

func TestImmutableStateCheckSignatureMLDSA(t *testing.T) {
	s, err := signer.NewSigner("./../../../test/signer/mldsa87.key")
	require.NoError(t, err)

	state := &ImmutableState{Db: "defaultdb", TxId: 42, TxHash: make([]byte, 32)}
	sig, pub, err := s.Sign(state.ToBytes())
	require.NoError(t, err)
	state.Signature = &Signature{Signature: sig, PublicKey: pub}

	pk, err := signer.ParsePublicKeyFile("./../../../test/signer/mldsa87.pub")
	require.NoError(t, err)
	require.NoError(t, state.CheckSignature(pk))

	ecPK, err := signer.ParsePublicKeyFile("./../../../test/signer/ec3.pub")
	require.NoError(t, err)
	require.ErrorIs(t, state.CheckSignature(ecPK), signer.ErrKeyCannotBeVerified)

	state.TxId++
	require.ErrorIs(t, state.CheckSignature(pk), signer.ErrKeyCannotBeVerified)
}

func TestImmutableStateToBytes(t *testing.T) {
	alh := sha256.Sum256([]byte("alh"))
	alh512 := digest.SHA512.Sum([]byte("alh")).Bytes()

	for _, tc := range []struct {
		name     string
		state    *ImmutableState
		expected string
	}{
		{
			name:     "sha256 state, bytes signed before configurable hash algorithms",
			state:    &ImmutableState{Db: "defaultdb", TxId: 7, TxHash: alh[:]},
			expected: "0000000964656661756c7464620000000000000007f35e847ea336984240b3a34112101347b6dd7c60b32c59da37f223e6e3660834",
		},
		{
			name:     "empty alh keeps 32 zero bytes",
			state:    &ImmutableState{Db: "defaultdb"},
			expected: "0000000964656661756c746462" + "0000000000000000" + hex.EncodeToString(make([]byte, 32)),
		},
		{
			name:     "sha512 state",
			state:    &ImmutableState{Db: "defaultdb", TxId: 7, TxHash: alh512},
			expected: "0000000964656661756c7464620000000000000007" + hex.EncodeToString(alh512),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, hex.EncodeToString(tc.state.ToBytes()))
		})
	}
}

func TestResponseHashAlgorithm(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state       *ImmutableState
		eh          []byte
		expected    digest.Algorithm
		expectedErr error
	}{
		{name: "no state", eh: make([]byte, 48), expected: digest.SHA384},
		{name: "state without alh", state: &ImmutableState{}, eh: make([]byte, 64), expected: digest.SHA512},
		{name: "matching state", state: &ImmutableState{TxId: 1, TxHash: make([]byte, 64)}, eh: make([]byte, 64), expected: digest.SHA512},
		{name: "sha256 state, sha512 response", state: &ImmutableState{TxId: 1, TxHash: make([]byte, 32)}, eh: make([]byte, 64), expectedErr: ErrHashAlgorithmMismatch},
		{name: "sha512 state, sha256 response", state: &ImmutableState{TxId: 1, TxHash: make([]byte, 64)}, eh: make([]byte, 32), expectedErr: ErrHashAlgorithmMismatch},
		{name: "unknown digest size", eh: make([]byte, 20), expectedErr: digest.ErrUnknownAlgorithm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			alg, err := ResponseHashAlgorithm(tc.state, &TxHeader{EH: tc.eh})
			require.ErrorIs(t, err, tc.expectedErr)
			require.Equal(t, tc.expected, alg)
		})
	}
}

func TestTxHeaderFromProtoHashAlgorithm(t *testing.T) {
	for _, alg := range []digest.Algorithm{digest.SHA256, digest.SHA384, digest.SHA512} {
		t.Run(alg.String(), func(t *testing.T) {
			d := bytes.Repeat([]byte{1}, alg.Size())

			hdr, err := TxHeaderFromProto(&TxHeader{PrevAlh: d, EH: d, BlRoot: d})
			require.NoError(t, err)
			require.Equal(t, alg, hdr.Eh.Algorithm())
			require.Equal(t, d, hdr.Eh.Bytes())
		})
	}
}

func TestTxHeaderFromProtoInvalidDigests(t *testing.T) {
	d := func(n int) []byte { return bytes.Repeat([]byte{1}, n) }

	for _, tc := range []struct {
		name        string
		hdr         *TxHeader
		expectedErr error
	}{
		{name: "mixed algorithms", hdr: &TxHeader{PrevAlh: d(32), EH: d(64), BlRoot: d(64)}, expectedErr: store.ErrIllegalArguments},
		{name: "unknown size", hdr: &TxHeader{PrevAlh: d(31), EH: d(32), BlRoot: d(32)}, expectedErr: digest.ErrUnknownAlgorithm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := TxHeaderFromProto(tc.hdr)
			require.ErrorIs(t, err, tc.expectedErr)
		})
	}
}

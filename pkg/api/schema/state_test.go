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
	"testing"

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

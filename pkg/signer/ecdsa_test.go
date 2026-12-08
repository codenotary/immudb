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

package signer

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/asn1"
	"encoding/pem"
	"io/ioutil"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewSigner(t *testing.T) {
	s, err := NewSigner("./../../test/signer/ec3.key")
	require.NoError(t, err)
	var i interface{} = s
	_, ok := i.(Signer)
	require.True(t, ok)
}

func TestNewSignerFromPKey(t *testing.T) {
	privateKeyBytes, _ := ioutil.ReadFile("./../../test/signer/ec3.key")
	privateKeyBlock, _ := pem.Decode(privateKeyBytes)
	pk, _ := x509.ParseECPrivateKey(privateKeyBlock.Bytes)
	r := strings.NewReader("")
	s := NewSignerFromPKey(r, pk)
	var i interface{} = s
	_, ok := i.(Signer)
	require.True(t, ok)
}

func TestNewSignerKeyNotExistent(t *testing.T) {
	s, err := NewSigner("./not_exists")
	require.ErrorIs(t, err, syscall.ENOENT)
	require.Nil(t, s)
}

func TestNewSignerNoKeyFound(t *testing.T) {
	s, err := NewSigner("./../../test/signer/unparsable.key")
	require.ErrorContains(t, err, "no ecdsa key found in provided signing key file")
	require.Nil(t, s)
}

func TestNewSignerKeyUnparsable(t *testing.T) {
	s, err := NewSigner("./../../test/signer/ec3.pub")
	require.ErrorContains(t, err, "x509: failed to parse EC private key")
	require.Nil(t, s)
}

func TestSignature_Sign(t *testing.T) {
	s, err := NewSigner("./../../test/signer/ec3.key")
	require.NoError(t, err)
	rawMessage := sha256.Sum256([]byte(`myhash`))
	_, _, err = s.Sign(rawMessage[:])
	require.NoError(t, err)
}

func TestSignature_Verify(t *testing.T) {
	s, err := NewSigner("./../../test/signer/ec3.key")
	require.NoError(t, err)

	rawMessage := sha256.Sum256([]byte(`myhash`))
	signature, publicKey, _ := s.Sign(rawMessage[:])
	ecdsaPK, err := UnmarshalKey(publicKey)
	require.NoError(t, err)
	err = Verify(rawMessage[:], signature, ecdsaPK)
	require.NoError(t, err)
}

func TestSignature_VerifyError(t *testing.T) {
	s, err := NewSigner("./../../test/signer/ec3.key")
	require.NoError(t, err)

	rawMessage := sha256.Sum256([]byte(`myhash`))
	_, publicKey, _ := s.Sign(rawMessage[:])
	ecdsaPK, err := UnmarshalKey(publicKey)
	require.NoError(t, err)
	err = Verify(rawMessage[:], []byte(`wrongsignature`), ecdsaPK)
	require.ErrorIs(t, err, ErrKeyCannotBeVerified)
}

func TestSignature_VerifyFalse(t *testing.T) {
	s, err := NewSigner("./../../test/signer/ec3.key")
	require.NoError(t, err)
	rawMessage := sha256.Sum256([]byte(`myhash`))
	_, publicKey, _ := s.Sign(rawMessage[:])
	sigToMarshal := ecdsaSignature{R: &big.Int{}, S: &big.Int{}}
	m, _ := asn1.Marshal(sigToMarshal)
	ecdsaPK, err := UnmarshalKey(publicKey)
	require.NoError(t, err)
	err = Verify(rawMessage[:], m, ecdsaPK)
	require.ErrorIs(t, err, ErrKeyCannotBeVerified)
}

func TestUnmarshalKey_Error(t *testing.T) {
	ecdsaPK, err := UnmarshalKey([]byte(`wrongkey`))
	require.Nil(t, ecdsaPK)
	require.ErrorIs(t, err, ErrInvalidPublicKey)
}

func TestNewSignerPKCS8(t *testing.T) {
	for _, tc := range []struct {
		name    string
		keyPath string
	}{
		{name: "ecdsa", keyPath: "./../../test/signer/ec_pkcs8.key"},
		{name: "ml-dsa-87", keyPath: "./../../test/signer/mldsa87.key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewSigner(tc.keyPath)
			require.NoError(t, err)

			payload := []byte(`myhash`)
			signature, publicKey, err := s.Sign(payload)
			require.NoError(t, err)

			pk, err := UnmarshalKey(publicKey)
			require.NoError(t, err)
			require.NoError(t, Verify(payload, signature, pk))
			require.ErrorIs(t, Verify([]byte(`tampered`), signature, pk), ErrKeyCannotBeVerified)
		})
	}
}

func TestNewSignerUnsupportedKeyType(t *testing.T) {
	_, sk, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(sk)
	require.NoError(t, err)
	keyPath := filepath.Join(t.TempDir(), "ed25519.key")
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600))

	s, err := NewSigner(keyPath)
	require.ErrorContains(t, err, "unsupported signing key type")
	require.Nil(t, s)
}

func TestVerifyAlgorithmConfusion(t *testing.T) {
	ecSigner, err := NewSigner("./../../test/signer/ec3.key")
	require.NoError(t, err)
	mlSigner, err := NewSigner("./../../test/signer/mldsa87.key")
	require.NoError(t, err)

	payload := []byte(`myhash`)
	ecSig, ecPub, err := ecSigner.Sign(payload)
	require.NoError(t, err)
	mlSig, mlPub, err := mlSigner.Sign(payload)
	require.NoError(t, err)

	ecPK, err := UnmarshalKey(ecPub)
	require.NoError(t, err)
	mlPK, err := UnmarshalKey(mlPub)
	require.NoError(t, err)

	require.ErrorIs(t, Verify(payload, mlSig, ecPK), ErrKeyCannotBeVerified)
	require.ErrorIs(t, Verify(payload, ecSig, mlPK), ErrKeyCannotBeVerified)
	require.ErrorIs(t, Verify(payload, ecSig, ed25519.PublicKey{}), ErrKeyCannotBeVerified)
}

func TestUnmarshalKeyMLDSA(t *testing.T) {
	for _, params := range []mldsa.Parameters{mldsa.MLDSA44(), mldsa.MLDSA65(), mldsa.MLDSA87()} {
		t.Run(params.String(), func(t *testing.T) {
			sk, err := mldsa.GenerateKey(params)
			require.NoError(t, err)

			pk, err := UnmarshalKey(sk.PublicKey().Bytes())
			require.NoError(t, err)
			require.True(t, sk.PublicKey().Equal(pk))
		})
	}

	pk, err := UnmarshalKey(make([]byte, mldsa.MLDSA87PublicKeySize-1))
	require.Nil(t, pk)
	require.ErrorIs(t, err, ErrInvalidPublicKey)
}

func TestParsePublicKeyFile(t *testing.T) {
	ecPK, err := ParsePublicKeyFile("./../../test/signer/ec3.pub")
	require.NoError(t, err)
	require.IsType(t, &ecdsa.PublicKey{}, ecPK)

	mlPK, err := ParsePublicKeyFile("./../../test/signer/mldsa87.pub")
	require.NoError(t, err)
	require.IsType(t, &mldsa.PublicKey{}, mlPK)

	s, err := NewSigner("./../../test/signer/mldsa87.key")
	require.NoError(t, err)
	payload := []byte(`myhash`)
	signature, _, err := s.Sign(payload)
	require.NoError(t, err)
	require.NoError(t, Verify(payload, signature, mlPK))

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(pub)
	require.NoError(t, err)
	keyPath := filepath.Join(t.TempDir(), "ed25519.pub")
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), 0o600))

	pk, err := ParsePublicKeyFile(keyPath)
	require.Nil(t, pk)
	require.ErrorIs(t, err, ErrInvalidPublicKey)
}

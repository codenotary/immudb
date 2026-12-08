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
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"math/big"
)

var ErrInvalidPublicKey = errors.New("invalid public key")
var ErrKeyCannotBeVerified = errors.New("key cannot be verified")

type signer struct {
	rand       io.Reader
	privateKey *ecdsa.PrivateKey
}

type mldsaSigner struct {
	privateKey *mldsa.PrivateKey
}

type ecdsaSignature struct {
	R *big.Int
	S *big.Int
}

// NewSigner returns a signer object. It requires a private key file path: an ECDSA key (SEC1 or PKCS#8) or an ML-DSA key (PKCS#8). Ex: openssl ecparam -name prime256v1 -genkey -noout -out ec.key
func NewSigner(privateKeyPath string) (Signer, error) {
	privateKeyBytes, err := ioutil.ReadFile(privateKeyPath)
	if err != nil {
		return nil, err
	}
	privateKeyBlock, _ := pem.Decode(privateKeyBytes)
	if privateKeyBlock == nil {
		return nil, errors.New("no ecdsa key found in provided signing key file")
	}
	if privateKeyBlock.Type != "PRIVATE KEY" {
		privateKey, err := x509.ParseECPrivateKey(privateKeyBlock.Bytes)
		if err != nil {
			return nil, err
		}
		return signer{rand: rand.Reader, privateKey: privateKey}, nil
	}
	privateKey, err := x509.ParsePKCS8PrivateKey(privateKeyBlock.Bytes)
	if err != nil {
		return nil, err
	}
	switch k := privateKey.(type) {
	case *ecdsa.PrivateKey:
		return signer{rand: rand.Reader, privateKey: k}, nil
	case *mldsa.PrivateKey:
		return mldsaSigner{privateKey: k}, nil
	default:
		return nil, fmt.Errorf("unsupported signing key type %T: only ECDSA and ML-DSA keys are accepted", privateKey)
	}
}

// NewSignerFromPKey returns a signer from a io.Reader and a *ecdsa.PrivateKey.
func NewSignerFromPKey(r io.Reader, pk *ecdsa.PrivateKey) Signer {
	return signer{rand: r, privateKey: pk}
}

// sign sign a payload and returns asn1 marshal byte sequence
func (sig signer) Sign(payload []byte) ([]byte, []byte, error) {
	hash := sha256.Sum256(payload)
	r, s, err := ecdsa.Sign(sig.rand, sig.privateKey, hash[:])
	if err != nil {
		return nil, nil, err
	}
	sigToMarshal := ecdsaSignature{R: r, S: s}
	m, _ := asn1.Marshal(sigToMarshal)
	pk := sig.privateKey.PublicKey
	p := elliptic.Marshal(pk.Curve, pk.X, pk.Y)

	return m, p, nil
}

func (sig mldsaSigner) Sign(payload []byte) ([]byte, []byte, error) {
	m, err := sig.privateKey.Sign(nil, payload, nil)
	if err != nil {
		return nil, nil, err
	}
	return m, sig.privateKey.PublicKey().Bytes(), nil
}

// UnmarshalKey decodes a P-256 uncompressed point or an ML-DSA-44/65/87 public key, told apart by length.
func UnmarshalKey(publicKey []byte) (crypto.PublicKey, error) {
	for _, params := range []mldsa.Parameters{mldsa.MLDSA44(), mldsa.MLDSA65(), mldsa.MLDSA87()} {
		if len(publicKey) == params.PublicKeySize() {
			pk, err := mldsa.NewPublicKey(params, publicKey)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidPublicKey, err)
			}
			return pk, nil
		}
	}
	x, y := elliptic.Unmarshal(elliptic.P256(), publicKey)
	if x == nil {
		return nil, ErrInvalidPublicKey
	}
	return &ecdsa.PublicKey{Curve: elliptic.P256(), X: x, Y: y}, nil
}

// verify verifies a signed payload
func Verify(payload []byte, signature []byte, publicKey crypto.PublicKey) error {
	switch pk := publicKey.(type) {
	case *ecdsa.PublicKey:
		return verifyECDSA(payload, signature, pk)
	case *mldsa.PublicKey:
		if err := mldsa.Verify(pk, payload, signature, nil); err != nil {
			return fmt.Errorf("%w: %v", ErrKeyCannotBeVerified, err)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported public key type %T", ErrKeyCannotBeVerified, publicKey)
	}
}

func verifyECDSA(payload []byte, signature []byte, publicKey *ecdsa.PublicKey) error {
	hash := sha256.Sum256(payload)
	es := ecdsaSignature{}
	if _, err := asn1.Unmarshal(signature, &es); err != nil {
		return fmt.Errorf("%w: %v", ErrKeyCannotBeVerified, err)
	}
	if !ecdsa.Verify(publicKey, hash[:], es.R, es.S) {
		return ErrKeyCannotBeVerified
	}
	return nil
}

func ParsePublicKeyFile(filePath string) (crypto.PublicKey, error) {
	publicKeyBytes, err := ioutil.ReadFile(filePath)
	if err != nil {
		return nil, err
	}
	publicKeyBlock, _ := pem.Decode(publicKeyBytes)
	if publicKeyBlock == nil {
		return nil, errors.New("no ecdsa key found in provided public key file")
	}
	cert, err := x509.ParsePKIXPublicKey(publicKeyBlock.Bytes)
	if err != nil {
		return nil, err
	}
	switch cert.(type) {
	case *ecdsa.PublicKey, *mldsa.PublicKey:
		return cert, nil
	default:
		return nil, fmt.Errorf("%w: unsupported public key type %T", ErrInvalidPublicKey, cert)
	}
}

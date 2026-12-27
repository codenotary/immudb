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

package client

import (
	"crypto/tls"
	"path/filepath"
	"testing"
	"time"

	"github.com/codenotary/immudb/pkg/cert"
	"github.com/stretchr/testify/require"
)

func TestTLSCurvePreferences(t *testing.T) {
	testCases := []struct {
		name           string
		keyExchange    string
		expectedCurves []tls.CurveID
		expectedErr    string
	}{
		{name: "empty", keyExchange: ""},
		{name: "default", keyExchange: "default"},
		{name: "mlkem1024", keyExchange: "mlkem1024", expectedCurves: []tls.CurveID{tls.MLKEM1024}},
		{name: "unknown", keyExchange: "x25519", expectedErr: `invalid tls-key-exchange "x25519"`},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			curves, err := TLSCurvePreferences(tc.keyExchange)
			if tc.expectedErr != "" {
				require.ErrorContains(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectedCurves, curves)
		})
	}
}

func TestOpenSessionRejectsUnknownTLSKeyExchange(t *testing.T) {
	c := NewClient().WithOptions(DefaultOptions().WithTLSKeyExchange("x25519"))

	err := c.OpenSession(t.Context(), []byte("immudb"), []byte("immudb"), "defaultdb")
	require.ErrorContains(t, err, "invalid tls-key-exchange")
}

func TestTLSKeyExchangeHandshakeWithMLKEM1024Server(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	require.NoError(t, cert.GenerateSelfSignedCert(certPath, keyPath, "immudb", time.Hour, "rsa"))

	serverCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	require.NoError(t, err)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates:     []tls.Certificate{serverCert},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.MLKEM1024},
	})
	require.NoError(t, err)
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.(*tls.Conn).Handshake()
			conn.Close()
		}
	}()

	testCases := []struct {
		keyExchange string
		expectOK    bool
	}{
		{keyExchange: "mlkem1024", expectOK: true},
		{keyExchange: "default", expectOK: false},
	}

	for _, tc := range testCases {
		t.Run(tc.keyExchange, func(t *testing.T) {
			curves, err := TLSCurvePreferences(tc.keyExchange)
			require.NoError(t, err)

			conn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{
				InsecureSkipVerify: true,
				CurvePreferences:   curves,
			})
			if !tc.expectOK {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			defer conn.Close()
			require.Equal(t, tls.MLKEM1024, conn.ConnectionState().CurveID)
		})
	}
}

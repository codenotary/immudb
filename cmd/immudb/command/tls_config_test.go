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

package immudb

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

var key = `
-----BEGIN PRIVATE KEY-----
MIIBVAIBADANBgkqhkiG9w0BAQEFAASCAT4wggE6AgEAAkEApIGvkc3ROIC18zdL
K3I4VhKmY7gq1YU53dIwikrd5uy/fjUTmW73rLlthkV1zPvG/34rsW9kMDanmndb
QENmHwIDAQABAkEAkOW9vCJaP3d3TCQO7NStdHr23eywpeO0BYMGyDiLXcMOcjaT
MrkeCMyXsgtIaoh/sPFO356z2DXjz8Z4PY53EQIhANPSp0dOKi4OeqHdSsj8wjwt
eeAxCcASe3cz18gnBUB5AiEAxtDJ3spTLNogOoOzQA8g7rVT8xW5R5xQwfmvZwQx
JVcCICAIkGGZMYnLiMInzCJ/DwS4v+CmqdnRMbjCL1TGieXJAiBvQXNWCx6UYNPc
KsrqNA0Xx7zcsPFn01+VzOWM3lmqLQIgdUukJDJHjdX203wOJMd51jq3I+c1n09A
SXr+Ea7CjsE=
-----END PRIVATE KEY-----
`

var cert = `
-----BEGIN CERTIFICATE-----
MIIB4TCCAYugAwIBAgIUIZwZa1cYqrwK+McrPStDwFD+e1AwDQYJKoZIhvcNAQEL
BQAwRTELMAkGA1UEBhMCQVUxEzARBgNVBAgMClNvbWUtU3RhdGUxITAfBgNVBAoM
GEludGVybmV0IFdpZGdpdHMgUHR5IEx0ZDAeFw0yMTA3MTYxNDMwMThaFw0yMjA3
MTYxNDMwMThaMEUxCzAJBgNVBAYTAkFVMRMwEQYDVQQIDApTb21lLVN0YXRlMSEw
HwYDVQQKDBhJbnRlcm5ldCBXaWRnaXRzIFB0eSBMdGQwXDANBgkqhkiG9w0BAQEF
AANLADBIAkEApIGvkc3ROIC18zdLK3I4VhKmY7gq1YU53dIwikrd5uy/fjUTmW73
rLlthkV1zPvG/34rsW9kMDanmndbQENmHwIDAQABo1MwUTAdBgNVHQ4EFgQU+ENZ
1LFa7+HsPySAYZuPgz2tufkwHwYDVR0jBBgwFoAU+ENZ1LFa7+HsPySAYZuPgz2t
ufkwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAANBAHnfiyFv0PYoCCIW
d/ax/lUR3RCVV6A+hzTgOhYKvoV1U6iX21hUarcm6MB6qaeORCHfQzQpn62nRe6X
4LbTf3k=
-----END CERTIFICATE-----
`

func TestSetUpTLS(t *testing.T) {
	_, err := setUpTLS("banana", "", "banana", false, false, "1.3", "default", "rsa")
	require.Error(t, err)
	_, err = setUpTLS("banana", "banana", "banana", false, false, "1.3", "default", "rsa")
	require.Error(t, err)
	_, err = setUpTLS("", "", "", true, false, "1.3", "default", "rsa")
	require.Error(t, err)
	_, err = setUpTLS("banana", "", "", true, false, "1.3", "default", "rsa")
	require.Error(t, err)

	defer os.Remove("xxkey.pem")
	f, _ := os.Create("xxkey.pem")
	fmt.Fprint(f, key)
	f.Close()

	defer os.Remove("xxcert.pem")
	f, _ = os.Create("xxcert.pem")
	fmt.Fprint(f, cert)
	f.Close()

	_, err = setUpTLS("xxkey.pem", "xxcert.pem", "banana", true, false, "1.3", "default", "rsa")
	require.Error(t, err)
}

func TestSetUpTLSWithAutoHTTPS(t *testing.T) {
	t.Run("use specified paths", func(t *testing.T) {
		tempDir := t.TempDir()

		certFile := filepath.Join(tempDir, "immudb.cert")
		keyFile := filepath.Join(tempDir, "immudb.key")

		tlsConfig, err := setUpTLS(certFile, keyFile, "", false, false, "1.3", "default", "rsa")
		require.Error(t, err)
		require.Nil(t, tlsConfig)

		tlsConfig, err = setUpTLS(certFile, keyFile, "", false, true, "1.3", "default", "rsa")
		require.NoError(t, err)
		require.NotNil(t, tlsConfig)

		require.FileExists(t, certFile)
		require.FileExists(t, keyFile)

		tlsConfig, err = setUpTLS(certFile, keyFile, "", false, false, "1.3", "default", "rsa")
		require.NoError(t, err)
		require.NotNil(t, tlsConfig)
	})

	t.Run("use default paths", func(t *testing.T) {
		certPath, keyPath, err := getCertAndKeyPath("", "", true)
		require.NoError(t, err)

		defer func() {
			os.RemoveAll(certPath)
			os.Remove(keyPath)
		}()

		tlsConfig, err := setUpTLS("", "", "", false, true, "1.3", "default", "rsa")
		require.NoError(t, err)
		require.NotNil(t, tlsConfig)

		require.FileExists(t, certPath)
		require.FileExists(t, keyPath)
	})
}

func TestSetUpTLSVersionAndKeyExchange(t *testing.T) {
	testCases := []struct {
		name           string
		minVersion     string
		keyExchange    string
		autoCertKey    string
		expectedErr    string
		expectedMinVer uint16
		expectedCurves []tls.CurveID
	}{
		{name: "defaults", minVersion: "1.3", keyExchange: "default", autoCertKey: "rsa", expectedMinVer: tls.VersionTLS13},
		{name: "tls 1.2 allowed", minVersion: "1.2", keyExchange: "default", autoCertKey: "rsa", expectedMinVer: tls.VersionTLS12},
		{name: "mlkem1024 with mldsa87", minVersion: "1.3", keyExchange: "mlkem1024", autoCertKey: "mldsa87", expectedMinVer: tls.VersionTLS13, expectedCurves: []tls.CurveID{tls.MLKEM1024}},
		{name: "invalid min version", minVersion: "1.1", keyExchange: "default", autoCertKey: "rsa", expectedErr: "invalid tls-min-version"},
		{name: "empty min version", minVersion: "", keyExchange: "default", autoCertKey: "rsa", expectedErr: "invalid tls-min-version"},
		{name: "invalid key exchange", minVersion: "1.3", keyExchange: "x25519", autoCertKey: "rsa", expectedErr: "invalid tls-key-exchange"},
		{name: "invalid auto cert key", minVersion: "1.3", keyExchange: "default", autoCertKey: "ecdsa", expectedErr: "invalid auto-cert-key"},
		{name: "mlkem1024 with tls 1.2", minVersion: "1.2", keyExchange: "mlkem1024", autoCertKey: "rsa", expectedErr: "require tls-min-version 1.3"},
		{name: "mldsa87 with tls 1.2", minVersion: "1.2", keyExchange: "default", autoCertKey: "mldsa87", expectedErr: "require tls-min-version 1.3"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()

			tlsConfig, err := setUpTLS(filepath.Join(dir, "key.pem"), filepath.Join(dir, "cert.pem"), "", false, true, tc.minVersion, tc.keyExchange, tc.autoCertKey)
			if tc.expectedErr != "" {
				require.ErrorContains(t, err, tc.expectedErr)
				require.Nil(t, tlsConfig)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.expectedMinVer, tlsConfig.MinVersion)
			require.Equal(t, tc.expectedCurves, tlsConfig.CurvePreferences)
		})
	}
}

func TestSetUpTLSHandshake(t *testing.T) {
	handshake := func(t *testing.T, serverConfig, clientConfig *tls.Config) (tls.ConnectionState, error) {
		l, err := tls.Listen("tcp", "127.0.0.1:0", serverConfig)
		require.NoError(t, err)
		defer l.Close()

		go func() {
			conn, err := l.Accept()
			if err == nil {
				conn.(*tls.Conn).Handshake()
				conn.Close()
			}
		}()

		conn, err := tls.Dial("tcp", l.Addr().String(), clientConfig)
		if err != nil {
			return tls.ConnectionState{}, err
		}
		defer conn.Close()
		return conn.ConnectionState(), nil
	}

	t.Run("mldsa87 and mlkem1024 negotiate TLS 1.3", func(t *testing.T) {
		dir := t.TempDir()
		certFile := filepath.Join(dir, "cert.pem")

		serverConfig, err := setUpTLS(filepath.Join(dir, "key.pem"), certFile, "", false, true, "1.3", "mlkem1024", "mldsa87")
		require.NoError(t, err)

		state, err := handshake(t, serverConfig, &tls.Config{
			RootCAs:          serverConfig.RootCAs,
			ServerName:       "localhost",
			CurvePreferences: []tls.CurveID{tls.MLKEM1024},
		})
		require.NoError(t, err)
		require.Equal(t, uint16(tls.VersionTLS13), state.Version)
		require.Equal(t, tls.MLKEM1024, state.CurveID)
		require.Equal(t, x509.MLDSA87, state.PeerCertificates[0].SignatureAlgorithm)
	})

	t.Run("default settings reject a TLS 1.2 client", func(t *testing.T) {
		dir := t.TempDir()

		serverConfig, err := setUpTLS(filepath.Join(dir, "key.pem"), filepath.Join(dir, "cert.pem"), "", false, true, "1.3", "default", "rsa")
		require.NoError(t, err)

		_, err = handshake(t, serverConfig, &tls.Config{
			RootCAs:    serverConfig.RootCAs,
			ServerName: "localhost",
			MaxVersion: tls.VersionTLS12,
		})
		require.ErrorContains(t, err, "protocol version")
	})
}

func TestEnsureCertAutoCertKeyMismatch(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")

	_, err := ensureCert(certPath, keyPath, true, "rsa")
	require.NoError(t, err)

	_, err = ensureCert(certPath, keyPath, true, "rsa")
	require.NoError(t, err)

	_, err = ensureCert(certPath, keyPath, true, "mldsa87")
	require.ErrorContains(t, err, certPath)
	require.ErrorContains(t, err, keyPath)
	require.ErrorContains(t, err, "delete both files")

	_, err = ensureCert(certPath, keyPath, false, "mldsa87")
	require.NoError(t, err)
}

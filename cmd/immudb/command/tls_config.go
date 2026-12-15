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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	tlscert "github.com/codenotary/immudb/pkg/cert"
	"github.com/codenotary/immudb/pkg/client"
)

const (
	certFileDefault = "immudb-cert.pem"
	keyFileDefault  = "immudb-key.pem"

	certOrganizationDefault = "immudb"
	certExpirationDefault   = 365 * 24 * time.Hour
)

var tlsMinVersions = map[string]uint16{"1.2": tls.VersionTLS12, "1.3": tls.VersionTLS13}

var autoCertKeyAlgorithms = map[string]x509.PublicKeyAlgorithm{"rsa": x509.RSA, "mldsa87": x509.MLDSA}

func setUpTLS(pkeyPath, certPath, ca string, mtls bool, autoCert bool, minVersion, keyExchange, autoCertKey string) (*tls.Config, error) {
	tlsMinVersion, ok := tlsMinVersions[minVersion]
	if !ok {
		return nil, fmt.Errorf("invalid tls-min-version %q: must be 1.3 or 1.2", minVersion)
	}

	curves, err := client.TLSCurvePreferences(keyExchange)
	if err != nil {
		return nil, err
	}

	if autoCertKey != "rsa" && autoCertKey != "mldsa87" {
		return nil, fmt.Errorf("invalid auto-cert-key %q: must be rsa or mldsa87", autoCertKey)
	}

	if tlsMinVersion < tls.VersionTLS13 && (keyExchange == "mlkem1024" || autoCertKey == "mldsa87") {
		return nil, errors.New("tls-key-exchange mlkem1024 and auto-cert-key mldsa87 require tls-min-version 1.3")
	}

	if (pkeyPath == "" && certPath != "") || (pkeyPath != "" && certPath == "") {
		return nil, fmt.Errorf("both certificate and private key paths must be specified or neither")
	}

	var c *tls.Config

	certPath, pkeyPath, err = getCertAndKeyPath(certPath, pkeyPath, autoCert)
	if err != nil {
		return nil, err
	}

	if certPath != "" && pkeyPath != "" {
		cert, err := ensureCert(certPath, pkeyPath, autoCert, autoCertKey)
		if err != nil {
			return nil, fmt.Errorf("failed to read client certificate or private key: %v", err)
		}

		c = &tls.Config{
			Certificates:     []tls.Certificate{*cert},
			ClientAuth:       tls.VerifyClientCertIfGiven,
			MinVersion:       tlsMinVersion,
			CurvePreferences: curves,
		}

		if autoCert {
			rootCert, err := os.ReadFile(certPath)
			if err != nil {
				return nil, fmt.Errorf("failed to read root cert: %v", err)
			}

			rootPool := x509.NewCertPool()
			if ok := rootPool.AppendCertsFromPEM(rootCert); !ok {
				return nil, fmt.Errorf("failed to read root cert")
			}
			c.RootCAs = rootPool
		}
	}

	if mtls && (certPath == "" || pkeyPath == "") {
		return nil, errors.New("in order to enable MTLS a certificate and private key are required")
	}

	// if CA is not provided there is an automatic load of local CA in os
	if mtls && ca != "" {
		certPool := x509.NewCertPool()
		// Trusted store, contain the list of trusted certificates. client has to use one of this certificate to be trusted by this server
		bs, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("failed to read client ca cert: %v", err)
		}

		ok := certPool.AppendCertsFromPEM(bs)
		if !ok {
			return nil, fmt.Errorf("failed to append client certs: %v", err)
		}
		c.ClientCAs = certPool
	}
	return c, nil
}

func loadCert(certPath, keyPath string) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load cert/key pair: %w", err)
	}
	return &cert, nil
}

func ensureCert(certPath, keyPath string, genCert bool, keyType string) (*tls.Certificate, error) {
	_, err1 := os.Stat(certPath)
	_, err2 := os.Stat(keyPath)

	if (os.IsNotExist(err1) || os.IsNotExist(err2)) && genCert {
		if err := tlscert.GenerateSelfSignedCert(certPath, keyPath, certOrganizationDefault, certExpirationDefault, keyType); err != nil {
			return nil, err
		}
	}
	cert, err := loadCert(certPath, keyPath)
	if err != nil || !genCert {
		return cert, err
	}
	if alg := cert.Leaf.PublicKeyAlgorithm; alg != autoCertKeyAlgorithms[keyType] {
		return nil, fmt.Errorf("existing certificate %s and key %s use %s, not the requested auto-cert-key %s: delete both files to regenerate them", certPath, keyPath, alg, keyType)
	}
	return cert, nil
}

func getCertAndKeyPath(certPath, keyPath string, useDefault bool) (string, string, error) {
	if !useDefault || (certPath != "" && keyPath != "") {
		return certPath, keyPath, nil
	}

	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", "", fmt.Errorf("cannot get user home directory: %w", err)
	}

	return filepath.Join(homeDir, "immudb", "ssl", certFileDefault),
		filepath.Join(homeDir, "immudb", "ssl", keyFileDefault),
		nil
}

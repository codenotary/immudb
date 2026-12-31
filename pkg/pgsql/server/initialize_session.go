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

package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/codenotary/immudb/pkg/client"
	"github.com/codenotary/immudb/pkg/database"
	pserr "github.com/codenotary/immudb/pkg/pgsql/errors"
	bm "github.com/codenotary/immudb/pkg/pgsql/server/bmessages"
	fm "github.com/codenotary/immudb/pkg/pgsql/server/fmessages"
	"github.com/codenotary/immudb/pkg/pgsql/server/pgmeta"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// InitializeSession
func (s *session) InitializeSession() (err error) {
	defer func() {
		if err != nil {
			s.HandleError(err)
			s.mr.CloseConnection()
		}
	}()

	lb := make([]byte, 4)
	if _, err := s.mr.Read(lb); err != nil {
		return err
	}
	pvb := make([]byte, 4)
	if _, err := s.mr.Read(pvb); err != nil {
		return err
	}

	s.protocolVersion = parseProtocolVersion(pvb)

	// SSL Request packet
	if s.protocolVersion == pgmeta.PgsqlSSLRequestProtocolVersion {
		if s.tlsConfig == nil || len(s.tlsConfig.Certificates) == 0 {
			// Respond with 'N' (no SSL) and continue — the client will
			// retry with a plaintext startup message per PG protocol spec.
			if _, err = s.writeMessage([]byte(`N`)); err != nil {
				return err
			}
		} else {
			if _, err = s.writeMessage([]byte(`S`)); err != nil {
				return err
			}

			if err = s.handshake(); err != nil {
				return err
			}
		}

		// Read the next startup message (plaintext retry or post-TLS startup)
		lb = make([]byte, 4)
		if _, err := s.mr.Read(lb); err != nil {
			return err
		}
		pvb = make([]byte, 4)
		if _, err := s.mr.Read(pvb); err != nil {
			return err
		}

		s.protocolVersion = parseProtocolVersion(pvb)
	}

	if !isValidProtocolVersion(s.protocolVersion) {
		return fmt.Errorf("%w: %s", pgmeta.ErrInvalidPgsqlProtocolVersion, s.protocolVersion)
	}

	// startup message
	connStringLenght := int(binary.BigEndian.Uint32(lb) - 8)
	if connStringLenght < 0 {
		return pserr.ErrMalformedMessage
	}

	if connStringLenght > pgmeta.MaxMsgSize {
		return pserr.ErrMessageTooLarge
	}

	connString := make([]byte, connStringLenght)

	if _, err := s.mr.Read(connString); err != nil {
		return err
	}

	pr := bufio.NewScanner(bytes.NewBuffer(connString))

	split := func(data []byte, atEOF bool) (int, []byte, error) {
		if atEOF && len(data) == 0 {
			return 0, nil, nil
		}
		if i := bytes.IndexByte(data, 0); i >= 0 {
			return i + 1, data[0:i], nil
		}
		if atEOF {
			return len(data), data, nil
		}
		return 0, nil, nil
	}

	pr.Split(split)

	pmap := make(map[string]string)

	for pr.Scan() {
		key := pr.Text()
		for pr.Scan() {
			value := pr.Text()
			if value != "" {
				pmap[key] = value
			}
			break
		}
	}

	s.connParams = pmap

	return nil
}

// HandleStartup errors are returned and handled in the caller
func (s *session) HandleStartup(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			s.HandleError(err)
			s.mr.CloseConnection()
		}
	}()

	user, ok := s.connParams["user"]
	if !ok || user == "" {
		return pserr.ErrUsernameNotprovided
	}
	s.user = user

	db, ok := s.connParams["database"]
	if !ok {
		return pserr.ErrDBNotprovided
	}

	s.db, err = s.dbList.GetByName(db)
	if err != nil {
		if errors.Is(err, database.ErrDatabaseNotExists) {
			return pserr.ErrDBNotExists
		}
		return err
	}

	if _, err = s.writeMessage(bm.AuthenticationCleartextPassword()); err != nil {
		return err
	}

	msg, _, err := s.nextMessage()
	if err != nil {
		return err
	}

	pw, ok := msg.(fm.PasswordMsg)
	if !ok || pw.GetSecret() == "" {
		return pserr.ErrPwNotprovided
	}

	var transportCredentials credentials.TransportCredentials

	if s.tlsConfig == nil || s.tlsConfig.RootCAs == nil {
		transportCredentials = insecure.NewCredentials()
	} else {
		config := &tls.Config{
			RootCAs:          s.tlsConfig.RootCAs,
			CurvePreferences: s.tlsConfig.CurvePreferences,
		}

		transportCredentials = credentials.NewTLS(config)
	}

	opts := client.DefaultOptions().
		WithAddress(s.immudbHost).
		WithPort(s.immudbPort).
		WithDisableIdentityCheck(true).
		WithDialOptions([]grpc.DialOption{grpc.WithTransportCredentials(transportCredentials)})

	s.client = client.NewClient().WithOptions(opts)

	err = s.client.OpenSession(ctx, []byte(user), []byte(pw.GetSecret()), db)
	if err != nil {
		return err
	}

	s.client.CurrentState(context.Background())

	sessionID := s.client.GetSessionID()
	s.ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs("sessionid", sessionID))

	s.log.Debugf("authentication successful for %s", user)
	if _, err := s.writeMessage(bm.AuthenticationOk()); err != nil {
		return err
	}

	if _, err := s.writeMessage(bm.ParameterStatus([]byte("standard_conforming_strings"), []byte("on"))); err != nil {
		return err
	}

	if _, err := s.writeMessage(bm.ParameterStatus([]byte("client_encoding"), []byte("UTF8"))); err != nil {
		return err
	}

	// server_version is needed by jdbc driver and pgAdmin
	if _, err := s.writeMessage(bm.ParameterStatus([]byte("server_version"), []byte(pgmeta.PgsqlServerVersion))); err != nil {
		return err
	}

	// server_version_num is required by pgAdmin to determine feature support
	if _, err := s.writeMessage(bm.ParameterStatus([]byte("server_version_num"), []byte(pgmeta.PgsqlServerVersionNum))); err != nil {
		return err
	}

	if _, err := s.writeMessage(bm.ParameterStatus([]byte("server_encoding"), []byte("UTF8"))); err != nil {
		return err
	}

	if _, err := s.writeMessage(bm.ParameterStatus([]byte("integer_datetimes"), []byte("on"))); err != nil {
		return err
	}

	if _, err := s.writeMessage(bm.ParameterStatus([]byte("DateStyle"), []byte("ISO, MDY"))); err != nil {
		return err
	}

	return nil
}

func parseProtocolVersion(payload []byte) string {
	major := int(binary.BigEndian.Uint16(payload[0:2]))
	minor := int(binary.BigEndian.Uint16(payload[2:4]))
	return fmt.Sprintf("%d.%d", major, minor)
}

func isValidProtocolVersion(version string) bool {
	return version == pgmeta.PgsqlProtocolVersion || version == pgmeta.PgsqlSSLRequestProtocolVersion
}

func (s *session) Close() error {
	s.mr.CloseConnection()

	if s.client != nil {
		return s.client.CloseSession(s.ctx)
	}

	return nil
}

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

package immuadmin

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestDatabaseHashAlgorithmFlag(t *testing.T) {
	cl := &commandline{}
	root := &cobra.Command{}
	cl.database(root)

	create, _, err := root.Find([]string{"database", "create"})
	require.NoError(t, err)

	update, _, err := root.Find([]string{"database", "update"})
	require.NoError(t, err)
	require.Nil(t, update.Flags().Lookup("hash-algorithm"))

	require.NoError(t, create.Flags().Parse([]string{"--hash-algorithm", "sha512"}))

	settings, err := prepareDatabaseNullableSettings(create.Flags())
	require.NoError(t, err)
	require.Equal(t, "sha512", settings.HashAlgorithm.GetValue())
	require.Contains(t, databaseNullableSettingsStr(settings), "hash-algorithm: sha512")
}

func TestDatabaseHashAlgorithmFlagUnset(t *testing.T) {
	cl := &commandline{}
	root := &cobra.Command{}
	cl.database(root)

	create, _, err := root.Find([]string{"database", "create"})
	require.NoError(t, err)

	settings, err := prepareDatabaseNullableSettings(create.Flags())
	require.NoError(t, err)
	require.Nil(t, settings.HashAlgorithm)
	require.NotContains(t, databaseNullableSettingsStr(settings), "hash-algorithm")
}

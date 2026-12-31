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

package sql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJoinConditionsOnBothTables(t *testing.T) {
	engine := setupCommonTest(t)

	_, _, err := engine.Exec(context.Background(), nil, `
		CREATE TABLE customers (id INTEGER, region VARCHAR[10], max_total INTEGER, note VARCHAR[20], PRIMARY KEY id);
		CREATE TABLE orders (id INTEGER, customer_id INTEGER, region VARCHAR[10], total INTEGER, PRIMARY KEY id);
		CREATE TABLE regions (code VARCHAR[2], id INTEGER, PRIMARY KEY code);

		INSERT INTO customers (id, region, max_total, note) VALUES
			(1, 'eu', 15, 'z'), (2, 'us', 50, 'longer than the code'), (3, 'eu', 5, 'a');

		INSERT INTO regions (code, id) VALUES ('eu', 1), ('as', 2), ('us', 3);

		INSERT INTO orders (id, customer_id, region, total) VALUES
			(10, 1, 'EU', 10), (11, 1, 'US', 20), (12, 2, 'US', 30), (13, 2, 'EU', 60), (14, 3, 'EU', 40);
	`, nil)
	require.NoError(t, err)

	const (
		innerJoin = "SELECT c.id, o.id FROM customers c INNER JOIN orders o ON "
		leftJoin  = "SELECT c.id, o.id FROM customers c LEFT JOIN orders o ON "
	)

	for _, tc := range []struct {
		name     string
		query    string
		params   map[string]interface{}
		expected [][]interface{}
	}{
		{
			name:     "NOT IN list in WHERE",
			query:    innerJoin + "o.customer_id = c.id WHERE o.id NOT IN (10, 12)",
			expected: [][]interface{}{{int64(1), int64(11)}, {int64(2), int64(13)}, {int64(3), int64(14)}},
		},
		{
			name:     "IN list in WHERE",
			query:    innerJoin + "o.customer_id = c.id WHERE o.id IN (10, 12)",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(2), int64(12)}},
		},
		{
			name:     "NOT IN list with a parameter",
			query:    innerJoin + "o.customer_id = c.id AND o.id NOT IN (@id, 12)",
			params:   map[string]interface{}{"id": 10},
			expected: [][]interface{}{{int64(1), int64(11)}, {int64(2), int64(13)}, {int64(3), int64(14)}},
		},
		{
			name:     "NOT IN list in a LEFT JOIN",
			query:    leftJoin + "o.customer_id = c.id AND o.id NOT IN (10, 14)",
			expected: [][]interface{}{{int64(1), int64(11)}, {int64(2), int64(12)}, {int64(2), int64(13)}, {int64(3), nil}},
		},
		{
			name:     "NOT IN list with a column of the other table",
			query:    innerJoin + "o.customer_id = c.id AND o.id NOT IN (c.id + 9, 14)",
			expected: [][]interface{}{{int64(1), int64(11)}, {int64(2), int64(12)}, {int64(2), int64(13)}},
		},
		{
			name:     "comparison of both tables after an equality",
			query:    innerJoin + "o.customer_id = c.id AND o.total <= c.max_total",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(2), int64(12)}},
		},
		{
			name:     "comparison of both tables before an equality in a LEFT JOIN",
			query:    leftJoin + "o.total <= c.max_total AND o.customer_id = c.id",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(2), int64(12)}, {int64(3), nil}},
		},
		{
			name:     "equality with an expression of the other table",
			query:    innerJoin + "o.customer_id = c.id AND o.id = c.id * 2 + 8",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(2), int64(12)}, {int64(3), int64(14)}},
		},
		{
			name:     "CASE with an operand of the joined table",
			query:    innerJoin + "o.customer_id = c.id AND (CASE o.id WHEN 10 THEN 1 WHEN 13 THEN 1 ELSE 0 END) = 1",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(2), int64(13)}},
		},
		{
			name:     "CASE with an operand of the other table",
			query:    innerJoin + "o.id = (CASE c.id WHEN 1 THEN 14 WHEN 2 THEN 10 END)",
			expected: [][]interface{}{{int64(1), int64(14)}, {int64(2), int64(10)}},
		},
		{
			name:     "equality only",
			query:    innerJoin + "o.customer_id = c.id",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(1), int64(11)}, {int64(2), int64(12)}, {int64(2), int64(13)}, {int64(3), int64(14)}},
		},
		{
			name:     "equality with an unqualified column of the joined table",
			query:    innerJoin + "customer_id = c.id",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(1), int64(11)}, {int64(2), int64(12)}, {int64(2), int64(13)}, {int64(3), int64(14)}},
		},
		{
			name:     "unqualified equality next to a qualified one",
			query:    leftJoin + "o.id = 10 AND customer_id = c.id",
			expected: [][]interface{}{{int64(1), int64(10)}, {int64(2), nil}, {int64(3), nil}},
		},
		{
			name:     "conditions on the joined table and on both tables",
			query:    leftJoin + "o.customer_id = c.id AND o.region = 'US' AND o.total <= c.max_total",
			expected: [][]interface{}{{int64(1), nil}, {int64(2), int64(12)}, {int64(3), nil}},
		},
		{
			name:     "value of the other table longer than the indexed column",
			query:    "SELECT c.id, r.id FROM customers c INNER JOIN regions r ON r.id = c.id AND r.code <= c.note",
			expected: [][]interface{}{{int64(1), int64(1)}, {int64(2), int64(2)}},
		},
		{
			name:     "NOT IN list in a correlated subquery",
			query:    "SELECT c.id FROM customers c WHERE EXISTS (SELECT o.id FROM orders o WHERE o.customer_id = c.id AND o.id NOT IN (12, 13, 14))",
			expected: [][]interface{}{{int64(1)}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := engine.queryAll(context.Background(), nil, tc.query, tc.params)
			require.NoError(t, err)

			actual := make([][]interface{}, len(rows))
			for i, row := range rows {
				for _, v := range row.ValuesByPosition {
					actual[i] = append(actual[i], v.RawValue())
				}
			}
			require.ElementsMatch(t, tc.expected, actual)
		})
	}
}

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

// Both tables have the columns id, status and info, and the values are chosen
// so that reading any of them from the wrong table changes the result.
func setupSubqueryScopeTest(t *testing.T) *Engine {
	engine := setupCommonTest(t)

	_, _, err := engine.Exec(context.Background(), nil, `
		CREATE TABLE customers (id INTEGER, status VARCHAR[10], info JSON, max_total INTEGER, PRIMARY KEY id);
		CREATE TABLE orders (id INTEGER, customer_id INTEGER, status VARCHAR[10], info JSON, total INTEGER, PRIMARY KEY id);

		INSERT INTO customers (id, status, info, max_total) VALUES
			(1, 'active', '{"src": "web"}', 100),
			(2, 'closed', '{"src": "shop"}', 100),
			(3, 'active', '{"src": "web"}', 5);

		INSERT INTO orders (id, customer_id, status, info, total) VALUES
			(10, 1, 'closed', '{"src": "shop"}', 10),
			(11, 1, 'closed', '{"src": "shop"}', 20),
			(12, 2, 'active', '{"src": "web"}', 30),
			(13, 3, 'closed', '{"src": "shop"}', 40);
	`, nil)
	require.NoError(t, err)

	return engine
}

func queryInts(t *testing.T, engine *Engine, query string, params map[string]interface{}) []int64 {
	rows, err := engine.queryAll(context.Background(), nil, query, params)
	require.NoError(t, err)

	vals := make([]int64, len(rows))
	for i, row := range rows {
		vals[i] = row.ValuesByPosition[0].RawValue().(int64)
	}
	return vals
}

func TestSubqueryColumnScope(t *testing.T) {
	engine := setupSubqueryScopeTest(t)

	for _, tc := range []struct {
		name     string
		where    string
		params   map[string]interface{}
		expected []int64
	}{
		{
			name:     "IN with a column that both tables have",
			where:    "id IN (SELECT customer_id FROM orders WHERE status = 'closed')",
			expected: []int64{1, 3},
		},
		{
			name:     "NOT IN with a column that both tables have",
			where:    "id NOT IN (SELECT customer_id FROM orders WHERE status = 'closed')",
			expected: []int64{2},
		},
		{
			name:     "EXISTS with a column that both tables have",
			where:    "EXISTS (SELECT 1 FROM orders WHERE customer_id = customers.id AND status = 'active')",
			expected: []int64{2},
		},
		{
			name:     "NOT EXISTS with a column that both tables have",
			where:    "NOT EXISTS (SELECT 1 FROM orders WHERE customer_id = customers.id AND status = 'active')",
			expected: []int64{1, 3},
		},
		{
			name:     "bound parameter",
			where:    "id IN (SELECT customer_id FROM orders WHERE status = @status)",
			params:   map[string]interface{}{"status": "active"},
			expected: []int64{2},
		},
		{
			name:     "negated list",
			where:    "id IN (SELECT customer_id FROM orders WHERE total NOT IN (30, 50))",
			expected: []int64{1, 3},
		},
		{
			name:     "JSON field",
			where:    "id IN (SELECT customer_id FROM orders WHERE info->'src' = 'web')",
			expected: []int64{2},
		},
		{
			name:     "JSON field of the outer table",
			where:    "EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = customers.id AND customers.info->'src' = 'web')",
			expected: []int64{1, 3},
		},
		{
			name:     "same table without aliases",
			where:    "max_total IN (SELECT max_total FROM customers WHERE customers.status = 'closed')",
			expected: []int64{1, 2},
		},
		{
			name:     "column of the outer table only",
			where:    "EXISTS (SELECT 1 FROM orders WHERE customer_id = customers.id AND total > max_total)",
			expected: []int64{3},
		},
		{
			name:     "column of a joined table",
			where:    "id IN (SELECT o.customer_id FROM (SELECT id AS oid, customer_id FROM orders) o INNER JOIN orders p ON p.id = o.oid WHERE status = 'active')",
			expected: []int64{2},
		},
		{
			name:     "column of a derived table",
			where:    "id IN (SELECT customer_id FROM (SELECT customer_id, status FROM orders) o WHERE status = 'active')",
			expected: []int64{2},
		},
		{
			name:     "column that a derived table does not expose",
			where:    "id IN (SELECT customer_id FROM (SELECT customer_id FROM orders) o WHERE status = 'active')",
			expected: []int64{1, 3},
		},
		{
			name:     "star over a derived table",
			where:    "id IN (SELECT customer_id FROM (SELECT * FROM orders) o WHERE status = 'active')",
			expected: []int64{2},
		},
		{
			name:     "column of a union",
			where:    "id IN (SELECT customer_id FROM (SELECT customer_id, status FROM orders UNION SELECT id, status FROM customers WHERE id > 3) o WHERE status = 'active')",
			expected: []int64{2},
		},
		{
			name:     "outer column in HAVING",
			where:    "id IN (SELECT MAX(customer_id) FROM orders WHERE customer_id = customers.id GROUP BY customer_id HAVING MAX(customer_id) < customers.max_total / 40)",
			expected: []int64{1},
		},
		{
			name:     "column of the table history",
			where:    "id IN (SELECT customer_id FROM (HISTORY OF orders) WHERE status = 'active')",
			expected: []int64{2},
		},
		{
			name:     "nested subqueries",
			where:    "id IN (SELECT customer_id FROM orders WHERE id IN (SELECT id FROM orders WHERE status = 'active'))",
			expected: []int64{2},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ids := queryInts(t, engine, "SELECT id FROM customers WHERE "+tc.where+" ORDER BY id", tc.params)
			require.Equal(t, tc.expected, ids)
		})
	}

	t.Run("common table expression", func(t *testing.T) {
		ids := queryInts(t, engine, `
			WITH o AS (SELECT customer_id, status FROM orders)
			SELECT id FROM customers WHERE id IN (SELECT customer_id FROM o WHERE status = 'active')`, nil)
		require.Equal(t, []int64{2}, ids)
	})

	t.Run("LATERAL join", func(t *testing.T) {
		totals := queryInts(t, engine, `
			SELECT o.total, c.id, c.status FROM customers c
			INNER JOIN LATERAL (SELECT total FROM orders WHERE customer_id = c.id AND status = 'active') o ON true`, nil)
		require.Equal(t, []int64{30}, totals)
	})

	t.Run("LATERAL join over bound values", func(t *testing.T) {
		vals := queryInts(t, engine, `
			SELECT v.col0, c.id, c.max_total FROM customers c
			INNER JOIN LATERAL (SELECT col0 FROM (VALUES (@a), (@b)) WHERE col0 > max_total) v ON true`,
			map[string]interface{}{"a": 7, "b": 1})
		require.Equal(t, []int64{7}, vals)
	})

	t.Run("view", func(t *testing.T) {
		_, _, err := engine.Exec(context.Background(), nil,
			"CREATE VIEW order_states AS SELECT customer_id, status FROM orders", nil)
		require.NoError(t, err)

		ids := queryInts(t, engine,
			"SELECT id FROM customers WHERE id IN (SELECT customer_id FROM order_states WHERE status = 'active')", nil)
		require.Equal(t, []int64{2}, ids)
	})

	t.Run("unknown column", func(t *testing.T) {
		_, err := engine.queryAll(context.Background(), nil,
			"SELECT id FROM customers WHERE id IN (SELECT customer_id FROM orders WHERE missing = 1)", nil)
		require.ErrorIs(t, err, ErrColumnDoesNotExist)
	})
}

func TestSubqueryKeepsAllClauses(t *testing.T) {
	engine := setupSubqueryScopeTest(t)

	for _, tc := range []struct {
		name     string
		where    string
		expected []int64
	}{
		{
			name:     "GROUP BY and HAVING",
			where:    "id IN (SELECT MAX(customer_id) FROM orders WHERE total > 0 GROUP BY status HAVING MAX(customer_id) < 3)",
			expected: []int64{2},
		},
		{
			name:     "ORDER BY and LIMIT",
			where:    "id IN (SELECT customer_id FROM orders WHERE total > 0 ORDER BY total DESC LIMIT 1)",
			expected: []int64{3},
		},
		{
			name:     "OFFSET",
			where:    "EXISTS (SELECT 1 FROM orders WHERE customer_id = customers.id LIMIT 1 OFFSET 1)",
			expected: []int64{1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ids := queryInts(t, engine, "SELECT id FROM customers WHERE "+tc.where+" ORDER BY id", nil)
			require.Equal(t, tc.expected, ids)
		})
	}
}

func TestSubqueryColumnScopeInDML(t *testing.T) {
	const filter = "WHERE id IN (SELECT customer_id FROM orders WHERE status = 'active')"

	t.Run("DELETE", func(t *testing.T) {
		engine := setupSubqueryScopeTest(t)

		_, _, err := engine.Exec(context.Background(), nil, "DELETE FROM customers "+filter, nil)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 3}, queryInts(t, engine, "SELECT id FROM customers", nil))
	})

	t.Run("UPDATE", func(t *testing.T) {
		engine := setupSubqueryScopeTest(t)

		_, _, err := engine.Exec(context.Background(), nil, "UPDATE customers SET max_total = 0 "+filter, nil)
		require.NoError(t, err)
		require.Equal(t, []int64{2}, queryInts(t, engine, "SELECT id FROM customers WHERE max_total = 0", nil))
	})
}

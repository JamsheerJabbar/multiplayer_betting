/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package simulate

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/noctarius/timescaledb-event-streamer/spi/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommitPublishesInsertUpdateDelete(t *testing.T) {
	sim := newExample(t)
	var seen []schema.Operation
	sim.Subscribe(func(event Event) {
		seen = append(seen, schema.Operation(event.Payload()[schema.FieldNameOperation].(string)))
	})

	events, err := sim.Run([][]Mutation{
		{{Op: "insert", Table: "example", After: map[string]any{"id": int64(1), "value": "one"}}},
		{{Op: "update", Table: "example", Key: map[string]any{"id": int64(1)}, After: map[string]any{"value": "two"}}},
		{{Op: "delete", Table: "example", Key: map[string]any{"id": int64(1)}}},
	})
	require.NoError(t, err)
	require.Len(t, events, 3)
	assert.Equal(t, []schema.Operation{schema.OP_CREATE, schema.OP_UPDATE, schema.OP_DELETE}, seen)

	update := events[1].Payload()
	before := update[schema.FieldNameBefore].(schema.Struct)
	after := update[schema.FieldNameAfter].(schema.Struct)
	assert.Equal(t, "one", before["value"])
	assert.Equal(t, "two", after["value"])
	assert.Equal(t, "sim.sandbox.public.example", events[0].Topic)
	assert.Equal(t, int64(1), events[0].Key["id"])

	source := events[0].Payload()[schema.FieldNameSource].(schema.Struct)
	assert.Equal(t, "sandbox", source[schema.FieldNameDatabase])
	assert.Equal(t, "example", source[schema.FieldNameTable])
	assert.EqualValues(t, 1, source[schema.FieldNameTxId])

	rows, err := sim.Rows("public", "example")
	require.NoError(t, err)
	assert.Empty(t, rows)
}

func TestFailedChangeRollsBackTheTransaction(t *testing.T) {
	sim := newExample(t)
	_, err := sim.Commit([]Mutation{
		{Op: "insert", Table: "example", After: map[string]any{"id": int64(1), "value": "kept"}},
		{Op: "insert", Table: "example", After: map[string]any{"id": int64(1), "value": "duplicate"}},
	})
	require.Error(t, err)

	rows, err := sim.Rows("public", "example")
	require.NoError(t, err)
	assert.Empty(t, rows)

	_, err = sim.Commit([]Mutation{
		{Op: "update", Table: "missing", Key: map[string]any{"id": int64(1)}, After: map[string]any{"value": "x"}},
	})
	require.Error(t, err)
}

func TestSubscriberSeesOnlyCommittedEvents(t *testing.T) {
	sim := newExample(t)
	count := 0
	unsubscribe := sim.Subscribe(func(Event) { count++ })
	_, err := sim.Commit([]Mutation{
		{Op: "insert", Table: "example", After: map[string]any{"id": float64(7), "value": "from-json"}},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, count)

	unsubscribe()
	_, err = sim.Commit([]Mutation{
		{Op: "delete", Table: "example", Key: map[string]any{"id": float64(7)}},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestLoadExampleCatalog(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok)
	catalog, err := LoadCatalogFile(filepath.Join(filepath.Dir(file), "schema.example.json"))
	require.NoError(t, err)
	assert.Equal(t, "sandbox", catalog.Database)
	assert.Equal(t, "example", catalog.Tables[0].Name)

	_, err = New(Catalog{Database: "sandbox", Tables: []Table{{
		Name:    "open",
		Columns: []Column{{Name: "note", Type: "string"}},
	}}})
	require.Error(t, err)
}

func newExample(t *testing.T) *Simulator {
	t.Helper()
	sim, err := New(Catalog{
		Database: "sandbox",
		Tables: []Table{{
			Name: "example",
			Columns: []Column{
				{Name: "id", Type: "int64", PrimaryKey: true},
				{Name: "value", Type: "string"},
			},
		}},
	})
	require.NoError(t, err)
	return sim
}

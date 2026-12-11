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

// Package simulate is an in-process CDC stream.
//
// Transactions are applied to tables described by a Catalog and published
// as the same change events the streamer emits (op, before, after, source).
// There is no PostgreSQL session and no Kafka, NATS, Redis, or HTTP client.
// Pass the catalog you want to stream; schema.example.json shows the file shape.
package simulate

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/noctarius/timescaledb-event-streamer/spi/schema"
)

// Mutation is one row change inside a simulated transaction.
// Op is insert, update, or delete.
// Insert reads After. Update reads Key plus After. Delete reads Key.
type Mutation struct {
	Op     string         `json:"op"`
	Schema string         `json:"schema"`
	Table  string         `json:"table"`
	Key    map[string]any `json:"key"`
	After  map[string]any `json:"after"`
}

// Event is one change handed to in-process subscribers.
type Event struct {
	Topic    string
	Key      schema.Struct
	Envelope schema.Struct
}

// Payload is the change record inside Envelope.
func (e Event) Payload() schema.Struct {
	payload, _ := e.Envelope[schema.FieldNamePayload].(schema.Struct)
	return payload
}

// Handler receives events in commit order.
type Handler func(Event)

// Simulator stores rows in memory and publishes committed changes.
type Simulator struct {
	catalog Catalog
	tables  map[string]*tableState
	nextTx  uint32
	nextLSN uint64

	mu          sync.Mutex
	subscribers []*subscription
}

type subscription struct {
	handler Handler
}

type tableState struct {
	def  Table
	rows map[string]schema.Struct
}

// New validates the catalog and returns an empty simulator.
func New(catalog Catalog) (*Simulator, error) {
	if err := catalog.validate(); err != nil {
		return nil, err
	}
	tables := make(map[string]*tableState, len(catalog.Tables))
	for _, table := range catalog.Tables {
		tables[table.id()] = &tableState{
			def:  table,
			rows: map[string]schema.Struct{},
		}
	}
	return &Simulator{
		catalog: catalog,
		tables:  tables,
		nextTx:  1,
		nextLSN: 1,
	}, nil
}

// Subscribe registers a consumer. The returned function removes it.
// Handlers run on the caller of Commit, in subscription order.
func (s *Simulator) Subscribe(handler Handler) func() {
	sub := &subscription{handler: handler}
	s.mu.Lock()
	s.subscribers = append(s.subscribers, sub)
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for i, item := range s.subscribers {
			if item == sub {
				s.subscribers = append(s.subscribers[:i], s.subscribers[i+1:]...)
				return
			}
		}
	}
}

// Commit applies every mutation or none of them, then publishes one event per change.
func (s *Simulator) Commit(changes []Mutation) ([]Event, error) {
	s.mu.Lock()
	events, err := s.commitLocked(changes)
	handlers := make([]Handler, len(s.subscribers))
	for i, sub := range s.subscribers {
		handlers[i] = sub.handler
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	for _, event := range events {
		for _, handler := range handlers {
			handler(event)
		}
	}
	return events, nil
}

// Run commits each transaction in order. A failed transaction leaves earlier ones committed.
func (s *Simulator) Run(transactions [][]Mutation) ([]Event, error) {
	published := make([]Event, 0)
	for i, changes := range transactions {
		events, err := s.Commit(changes)
		published = append(published, events...)
		if err != nil {
			return published, fmt.Errorf("transaction %d: %w", i+1, err)
		}
	}
	return published, nil
}

// Rows returns a copy of the current rows for one table.
func (s *Simulator) Rows(schemaName, tableName string) ([]schema.Struct, error) {
	if schemaName == "" {
		schemaName = "public"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.tables[schemaName+"."+tableName]
	if !ok {
		return nil, fmt.Errorf("unknown table %s.%s", schemaName, tableName)
	}
	rows := make([]schema.Struct, 0, len(state.rows))
	for _, row := range state.rows {
		rows = append(rows, copyRow(row))
	}
	return rows, nil
}

func (s *Simulator) commitLocked(changes []Mutation) ([]Event, error) {
	if len(changes) == 0 {
		return nil, fmt.Errorf("transaction has no changes")
	}
	drafts := map[string]*tableState{}
	for id, state := range s.tables {
		drafts[id] = &tableState{def: state.def, rows: copyRows(state.rows)}
	}

	txID := s.nextTx
	lsn := s.nextLSN
	staged := make([]Event, 0, len(changes))
	for i, change := range changes {
		event, err := applyChange(drafts, s.catalog.Database, txID, &lsn, change)
		if err != nil {
			return nil, fmt.Errorf("change %d: %w", i+1, err)
		}
		staged = append(staged, event)
	}

	s.tables = drafts
	s.nextTx++
	s.nextLSN = lsn
	return staged, nil
}

func applyChange(
	tables map[string]*tableState,
	database string,
	txID uint32,
	lsn *uint64,
	change Mutation,
) (Event, error) {
	schemaName := change.Schema
	if schemaName == "" {
		schemaName = "public"
	}
	state, ok := tables[schemaName+"."+change.Table]
	if !ok {
		return Event{}, fmt.Errorf("unknown table %s.%s", schemaName, change.Table)
	}

	switch strings.ToLower(change.Op) {
	case "insert", "c":
		return insertRow(state, database, txID, lsn, change.After)
	case "update", "u":
		return updateRow(state, database, txID, lsn, change.Key, change.After)
	case "delete", "d":
		return deleteRow(state, database, txID, lsn, change.Key)
	default:
		return Event{}, fmt.Errorf("op must be insert, update, or delete")
	}
}

func insertRow(state *tableState, database string, txID uint32, lsn *uint64, values map[string]any) (Event, error) {
	after, err := coerceRow(state.def, values, true)
	if err != nil {
		return Event{}, err
	}
	key, encoded, err := rowKey(state.def, after)
	if err != nil {
		return Event{}, err
	}
	if _, exists := state.rows[encoded]; exists {
		return Event{}, fmt.Errorf("primary key already exists")
	}
	state.rows[encoded] = after
	return makeEvent(state.def, database, txID, lsn, schema.OP_CREATE, key, nil, after), nil
}

func updateRow(
	state *tableState, database string, txID uint32, lsn *uint64, keyValues, values map[string]any,
) (Event, error) {
	encoded, key, err := givenKey(state.def, keyValues)
	if err != nil {
		return Event{}, err
	}
	current, exists := state.rows[encoded]
	if !exists {
		return Event{}, fmt.Errorf("row not found")
	}
	patch, err := coerceRow(state.def, values, false)
	if err != nil {
		return Event{}, err
	}
	for _, column := range state.def.primaryKey() {
		if _, ok := patch[column.Name]; ok {
			return Event{}, fmt.Errorf("primary key %s cannot change", column.Name)
		}
	}
	before := copyRow(current)
	after := copyRow(current)
	for name, value := range patch {
		after[name] = value
	}
	state.rows[encoded] = after
	return makeEvent(state.def, database, txID, lsn, schema.OP_UPDATE, key, before, after), nil
}

func deleteRow(state *tableState, database string, txID uint32, lsn *uint64, keyValues map[string]any) (Event, error) {
	encoded, key, err := givenKey(state.def, keyValues)
	if err != nil {
		return Event{}, err
	}
	current, exists := state.rows[encoded]
	if !exists {
		return Event{}, fmt.Errorf("row not found")
	}
	before := copyRow(current)
	delete(state.rows, encoded)
	return makeEvent(state.def, database, txID, lsn, schema.OP_DELETE, key, before, nil), nil
}

func makeEvent(
	table Table,
	database string,
	txID uint32,
	lsn *uint64,
	op schema.Operation,
	key, before, after schema.Struct,
) Event {
	position := pglogrepl.LSN(*lsn)
	*lsn++
	source := schema.Source(position, time.Now(), false, database, table.Schema, table.Name, &txID)
	source[schema.FieldNameTxId] = txID
	var payload schema.Struct
	switch op {
	case schema.OP_CREATE:
		payload = schema.CreateEvent(after, source)
	case schema.OP_UPDATE:
		payload = schema.UpdateEvent(before, after, source)
	default:
		payload = schema.DeleteEvent(before, source, true)
	}
	return Event{
		Topic:    fmt.Sprintf("sim.%s.%s.%s", database, table.Schema, table.Name),
		Key:      key,
		Envelope: schema.Envelope(nil, payload),
	}
}

func coerceRow(table Table, values map[string]any, full bool) (schema.Struct, error) {
	if values == nil {
		values = map[string]any{}
	}
	known := map[string]Column{}
	for _, column := range table.Columns {
		known[column.Name] = column
	}
	row := make(schema.Struct, len(values))
	for name, value := range values {
		column, ok := known[name]
		if !ok {
			return nil, fmt.Errorf("unknown column %s", name)
		}
		coerced, err := coerce(column, value)
		if err != nil {
			return nil, err
		}
		row[name] = coerced
	}
	if !full {
		return row, nil
	}
	for _, column := range table.Columns {
		if _, ok := row[column.Name]; ok {
			continue
		}
		if column.PrimaryKey {
			return nil, fmt.Errorf("missing primary key %s", column.Name)
		}
		row[column.Name] = nil
	}
	return row, nil
}

func coerce(column Column, value any) (any, error) {
	if value == nil {
		if column.PrimaryKey {
			return nil, fmt.Errorf("primary key %s cannot be null", column.Name)
		}
		return nil, nil
	}
	switch column.Type {
	case "int64":
		number, ok := asInt64(value)
		if !ok {
			return nil, fmt.Errorf("column %s expects int64", column.Name)
		}
		return number, nil
	case "float64":
		number, ok := asFloat64(value)
		if !ok {
			return nil, fmt.Errorf("column %s expects float64", column.Name)
		}
		return number, nil
	case "string":
		text, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("column %s expects string", column.Name)
		}
		return text, nil
	case "boolean":
		flag, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("column %s expects boolean", column.Name)
		}
		return flag, nil
	default:
		return nil, fmt.Errorf("column %s has unknown type %q", column.Name, column.Type)
	}
}

func asInt64(value any) (int64, bool) {
	switch number := value.(type) {
	case int:
		return int64(number), true
	case int64:
		return number, true
	case float64:
		if number != float64(int64(number)) {
			return 0, false
		}
		return int64(number), true
	default:
		return 0, false
	}
}

func asFloat64(value any) (float64, bool) {
	switch number := value.(type) {
	case float64:
		return number, true
	case int:
		return float64(number), true
	case int64:
		return float64(number), true
	default:
		return 0, false
	}
}

func givenKey(table Table, values map[string]any) (string, schema.Struct, error) {
	row, err := coerceRow(table, values, false)
	if err != nil {
		return "", nil, err
	}
	for _, column := range table.Columns {
		if !column.PrimaryKey {
			if _, ok := row[column.Name]; ok {
				return "", nil, fmt.Errorf("key must only include primary key columns")
			}
		}
	}
	key, encoded, err := rowKey(table, row)
	if err != nil {
		return "", nil, err
	}
	return encoded, key, nil
}

func rowKey(table Table, row schema.Struct) (schema.Struct, string, error) {
	key := make(schema.Struct)
	parts := make([]string, 0)
	for _, column := range table.primaryKey() {
		value, ok := row[column.Name]
		if !ok || value == nil {
			return nil, "", fmt.Errorf("missing primary key %s", column.Name)
		}
		key[column.Name] = value
		parts = append(parts, column.Name+"="+canon(value))
	}
	return key, strings.Join(parts, "\x1f"), nil
}

func canon(value any) string {
	switch typed := value.(type) {
	case int64:
		return strconv.FormatInt(typed, 10)
	case float64:
		return strconv.FormatFloat(typed, 'g', -1, 64)
	case string:
		return strconv.Quote(typed)
	case bool:
		return strconv.FormatBool(typed)
	default:
		return fmt.Sprint(typed)
	}
}

func copyRows(rows map[string]schema.Struct) map[string]schema.Struct {
	copied := make(map[string]schema.Struct, len(rows))
	for key, row := range rows {
		copied[key] = copyRow(row)
	}
	return copied
}

func copyRow(row schema.Struct) schema.Struct {
	copied := make(schema.Struct, len(row))
	for key, value := range row {
		copied[key] = value
	}
	return copied
}

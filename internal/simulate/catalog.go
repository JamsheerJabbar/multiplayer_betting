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
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

// Catalog is the table layout the simulator applies transactions against.
// Replace the example file with the schema for the stream you want to mock.
type Catalog struct {
	Database string  `json:"database"`
	Tables   []Table `json:"tables"`
}

// Table is one relation. Every table needs at least one primary key column.
type Table struct {
	Schema  string   `json:"schema"`
	Name    string   `json:"name"`
	Columns []Column `json:"columns"`
}

// Column is one field. Type is int64, float64, string, or boolean.
type Column struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	PrimaryKey bool   `json:"primaryKey"`
}

// LoadCatalogFile reads a catalog JSON file. The file is local; nothing is dialed.
func LoadCatalogFile(path string) (Catalog, error) {
	file, err := os.Open(path)
	if err != nil {
		return Catalog{}, fmt.Errorf("open catalog: %w", err)
	}
	defer file.Close()
	return LoadCatalog(file)
}

// LoadCatalog decodes a catalog from JSON.
func LoadCatalog(r io.Reader) (Catalog, error) {
	var catalog Catalog
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&catalog); err != nil {
		return Catalog{}, fmt.Errorf("decode catalog: %w", err)
	}
	if err := catalog.validate(); err != nil {
		return Catalog{}, err
	}
	return catalog, nil
}

func (c Catalog) validate() error {
	if strings.TrimSpace(c.Database) == "" {
		return fmt.Errorf("catalog database name is required")
	}
	seen := map[string]struct{}{}
	for i := range c.Tables {
		table := &c.Tables[i]
		if table.Schema == "" {
			table.Schema = "public"
		}
		if strings.TrimSpace(table.Name) == "" {
			return fmt.Errorf("catalog table name is required")
		}
		id := table.Schema + "." + table.Name
		if _, ok := seen[id]; ok {
			return fmt.Errorf("duplicate table %s", id)
		}
		seen[id] = struct{}{}
		if err := table.validate(); err != nil {
			return fmt.Errorf("table %s: %w", id, err)
		}
	}
	return nil
}

func (t Table) validate() error {
	if len(t.Columns) == 0 {
		return fmt.Errorf("needs at least one column")
	}
	names := map[string]struct{}{}
	keys := 0
	for _, column := range t.Columns {
		if strings.TrimSpace(column.Name) == "" {
			return fmt.Errorf("column name is required")
		}
		if _, ok := names[column.Name]; ok {
			return fmt.Errorf("duplicate column %s", column.Name)
		}
		names[column.Name] = struct{}{}
		switch column.Type {
		case "int64", "float64", "string", "boolean":
		default:
			return fmt.Errorf("column %s has unknown type %q", column.Name, column.Type)
		}
		if column.PrimaryKey {
			keys++
		}
	}
	if keys == 0 {
		return fmt.Errorf("needs a primary key")
	}
	return nil
}

func (t Table) id() string {
	return t.Schema + "." + t.Name
}

func (t Table) column(name string) (Column, bool) {
	for _, column := range t.Columns {
		if column.Name == name {
			return column, true
		}
	}
	return Column{}, false
}

func (t Table) primaryKey() []Column {
	keys := make([]Column, 0, 1)
	for _, column := range t.Columns {
		if column.PrimaryKey {
			keys = append(keys, column)
		}
	}
	return keys
}

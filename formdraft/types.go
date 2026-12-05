package formdraft

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

var (
	// ErrNotFound indicates that no draft exists for the key.
	ErrNotFound = errors.New("form draft not found")
	// ErrSchemaMismatch indicates that a persisted draft was captured with a
	// different set of field names. The draft values are intentionally not
	// returned.
	ErrSchemaMismatch = errors.New("form draft schema does not match")
	// ErrConflict indicates that the expected revision is no longer current.
	ErrConflict = errors.New("form draft revision conflict")
	// ErrUnknownField indicates that values contain a field outside the
	// current schema.
	ErrUnknownField = errors.New("form draft contains an unknown field")
	// ErrStoreClosed indicates that the store can no longer be used.
	ErrStoreClosed = errors.New("form draft store is closed")
	// ErrRevisionExhausted indicates that a draft cannot be revised again.
	ErrRevisionExhausted = errors.New("form draft revision exhausted")
)

// Key identifies one draft. Session separates signed-in users or browser
// sessions, Tab separates windows, and Form separates pages such as
// /register and /appointment.
type Key struct {
	Session string `json:"session"`
	Tab     string `json:"tab"`
	Form    string `json:"form"`
}

// Validate reports whether every key segment is present.
func (k Key) Validate() error {
	for name, value := range map[string]string{
		"session": k.Session,
		"tab":     k.Tab,
		"form":    k.Form,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("form draft key %s is required", name)
		}
	}
	return nil
}

func (k Key) canonical() string {
	data, _ := json.Marshal(k)
	return string(data)
}

// Values contains the submitted form fields. Values may be partial while a
// form is being filled out.
type Values map[string]string

// Schema is the complete set of field names accepted by one form version.
// Field order is irrelevant.
type Schema []string

// NewSchema returns a schema for the supplied field names. Validation happens
// when the schema is used by a Store.
func NewSchema(fields ...string) Schema {
	return Schema(fields)
}

func normalizeSchema(schema Schema) (Schema, error) {
	if len(schema) == 0 {
		return nil, errors.New("form draft schema requires at least one field")
	}
	normalized := make(Schema, len(schema))
	for i, field := range schema {
		field = strings.TrimSpace(field)
		if field == "" {
			return nil, errors.New("form draft schema contains an empty field")
		}
		normalized[i] = field
	}
	slices.Sort(normalized)
	for i := 1; i < len(normalized); i++ {
		if normalized[i] == normalized[i-1] {
			return nil, fmt.Errorf("form draft schema contains duplicate field %q", normalized[i])
		}
	}
	return normalized, nil
}

func schemaSignature(schema Schema) string {
	data, _ := json.Marshal(schema)
	return string(data)
}

func validateValues(schema Schema, values Values) error {
	allowed := make(map[string]struct{}, len(schema))
	for _, field := range schema {
		allowed[field] = struct{}{}
	}
	for field := range values {
		if _, ok := allowed[field]; !ok {
			return &UnknownFieldError{Field: field}
		}
	}
	return nil
}

func cloneValues(values Values) Values {
	if values == nil {
		return nil
	}
	cloned := make(Values, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

func cloneSchema(schema Schema) Schema {
	if schema == nil {
		return nil
	}
	return append(Schema(nil), schema...)
}

// UnknownFieldError identifies the first field outside the current schema.
type UnknownFieldError struct {
	Field string
}

func (e *UnknownFieldError) Error() string {
	return fmt.Sprintf("%v: %q", ErrUnknownField, e.Field)
}

func (e *UnknownFieldError) Unwrap() error {
	return ErrUnknownField
}

// Draft is one persisted form snapshot.
type Draft struct {
	Key       Key
	Schema    Schema
	Values    Values
	Revision  uint64
	UpdatedAt time.Time
}

func (d Draft) clone() Draft {
	d.Schema = cloneSchema(d.Schema)
	d.Values = cloneValues(d.Values)
	return d
}

type operation string

const (
	operationSave   operation = "save"
	operationDelete operation = "delete"
)

type record struct {
	Operation operation `json:"op"`
	Key       Key       `json:"key"`
	Schema    Schema    `json:"schema,omitempty"`
	Values    Values    `json:"values,omitempty"`
	Revision  uint64    `json:"revision"`
	UpdatedAt time.Time `json:"updated_at"`
}

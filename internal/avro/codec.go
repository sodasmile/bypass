// Package avro decodes Confluent wire-format Avro messages into Go maps for
// inspection by the filter engine.  Parsed schemas are cached so each unique
// schema ID pays the parse cost only once.
package avro

import (
	"fmt"
	"sync"

	goavro "github.com/hamba/avro/v2"
	"kafka-avro-filter/internal/registry"
)

// Codec decodes Avro payloads using schemas fetched from a Schema Registry.
// It is safe for concurrent use.
type Codec struct {
	reg *registry.Client

	mu      sync.RWMutex
	schemas map[int32]goavro.Schema
}

// New returns a Codec backed by the given Schema Registry client.
func New(reg *registry.Client) *Codec {
	return &Codec{
		reg:     reg,
		schemas: make(map[int32]goavro.Schema),
	}
}

// DecodeResult is the output of a successful decode.
type DecodeResult struct {
	Record   map[string]interface{}
	SchemaID int32
	// CacheHit is true when the schema was already cached locally.
	CacheHit bool
}

// Decode parses a Confluent wire-format message and returns the decoded record.
// Only the schema ID and avro binary are needed – the original raw bytes are
// left untouched and forwarded as-is when the message passes the filter, so
// no re-encoding is ever required.
func (c *Codec) Decode(raw []byte) (DecodeResult, error) {
	schemaID, payload, err := registry.ParseWireFormat(raw)
	if err != nil {
		return DecodeResult{}, fmt.Errorf("wire format: %w", err)
	}

	schema, cacheHit, err := c.getSchema(schemaID)
	if err != nil {
		return DecodeResult{}, fmt.Errorf("schema %d: %w", schemaID, err)
	}

	var record map[string]interface{}
	if err := goavro.Unmarshal(schema, payload, &record); err != nil {
		return DecodeResult{}, fmt.Errorf("avro decode: %w", err)
	}

	return DecodeResult{Record: record, SchemaID: schemaID, CacheHit: cacheHit}, nil
}

func (c *Codec) getSchema(id int32) (goavro.Schema, bool, error) {
	// Fast path
	c.mu.RLock()
	if s, ok := c.schemas[id]; ok {
		c.mu.RUnlock()
		return s, true, nil
	}
	c.mu.RUnlock()

	rawSchema, cacheHit, err := c.reg.GetSchema(id)
	if err != nil {
		return nil, false, err
	}

	schema, err := goavro.Parse(rawSchema)
	if err != nil {
		return nil, false, fmt.Errorf("parse schema: %w", err)
	}

	c.mu.Lock()
	c.schemas[id] = schema
	c.mu.Unlock()

	return schema, cacheHit, nil
}

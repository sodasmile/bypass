// Package registry implements a Confluent Schema Registry client with local
// in-memory caching to minimise remote calls on the hot path.
package registry

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// MagicByte is the first byte of every Confluent wire-format message.
const MagicByte byte = 0x00

// Client fetches and caches Avro schemas from a Confluent-compatible Schema
// Registry. All exported methods are safe for concurrent use.
type Client struct {
	baseURL  string
	username string
	password string
	http     *http.Client

	mu    sync.RWMutex
	cache map[int32]string // schema ID → raw schema JSON
}

// New creates a Client. username and password may be empty if the registry
// does not require authentication.
func New(baseURL, username, password string, timeout time.Duration) *Client {
	return &Client{
		baseURL:  baseURL,
		username: username,
		password: password,
		http: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns:        10,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		cache: make(map[int32]string),
	}
}

// GetSchema returns the raw Avro schema JSON for the given schema ID.
// Results are cached after the first successful fetch.
func (c *Client) GetSchema(id int32) (string, bool, error) {
	// Fast path: cache hit
	c.mu.RLock()
	if s, ok := c.cache[id]; ok {
		c.mu.RUnlock()
		return s, true, nil
	}
	c.mu.RUnlock()

	// Slow path: remote fetch
	schema, err := c.fetchSchema(id)
	if err != nil {
		return "", false, err
	}

	c.mu.Lock()
	c.cache[id] = schema
	c.mu.Unlock()

	return schema, false, nil
}

func (c *Client) fetchSchema(id int32) (string, error) {
	url := fmt.Sprintf("%s/schemas/ids/%d", c.baseURL, id)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return "", fmt.Errorf("build request: %w", err)
	}
	if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json")

	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("schema registry request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20)) // 1 MiB max
	if err != nil {
		return "", fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("schema registry HTTP %d: %s", resp.StatusCode, body)
	}

	var result struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return "", fmt.Errorf("decode response: %w", err)
	}
	return result.Schema, nil
}

// CacheSize returns the number of cached schemas.
func (c *Client) CacheSize() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.cache)
}

// --------------------------------------------------------------------------
// Confluent wire-format helpers
// --------------------------------------------------------------------------

// ParseWireFormat splits a Confluent wire-format payload into (schemaID, avroBinary).
// Wire format: 0x00 | schemaID (4 bytes big-endian) | avro binary
func ParseWireFormat(b []byte) (schemaID int32, payload []byte, err error) {
	if len(b) < 5 {
		return 0, nil, fmt.Errorf("payload too short (%d bytes)", len(b))
	}
	if b[0] != MagicByte {
		return 0, nil, fmt.Errorf("invalid magic byte 0x%02x (expected 0x00)", b[0])
	}
	return int32(binary.BigEndian.Uint32(b[1:5])), b[5:], nil
}

// WrapWireFormat prepends the Confluent wire-format header to avroBinary.
func WrapWireFormat(schemaID int32, avroBinary []byte) []byte {
	out := make([]byte, 5+len(avroBinary))
	out[0] = MagicByte
	binary.BigEndian.PutUint32(out[1:5], uint32(schemaID))
	copy(out[5:], avroBinary)
	return out
}

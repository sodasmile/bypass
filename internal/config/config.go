package config

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// FilterRule defines a single filter condition.
type FilterRule struct {
	// Field supports dot-notation for nested access: "user.profile.status"
	Field string `json:"field"`
	// Op: eq, ne, gt, gte, lt, lte, contains, not_contains, prefix, suffix, regex, exists, not_exists
	Op    string `json:"op"`
	Value string `json:"value"`
}

type Config struct {
	// Kafka connection
	Brokers       []string
	InputTopic    string
	OutputTopic   string
	ConsumerGroup string
	// -1 = latest (newest), -2 = earliest (oldest)
	StartOffset int64

	// SASL authentication (optional)
	SASLMechanism string // plain, scram-sha-256, scram-sha-512
	SASLUsername  string
	SASLPassword  string

	// TLS (optional)
	TLSEnabled bool

	// Schema Registry (required for Avro decoding)
	SchemaRegistryURL      string
	SchemaRegistryUsername string
	SchemaRegistryPassword string

	// Filter
	FilterRules []FilterRule
	// FilterMode: "and" (all rules must match) or "or" (any rule must match)
	FilterMode string

	// HTTP server
	HTTPPort int

	// Logging
	LogLevel slog.Level

	// Consumer tuning
	CommitInterval   time.Duration
	MaxBytes         int
	SchemaRegistryTimeout time.Duration
}

func Load() (*Config, error) {
	cfg := &Config{
		StartOffset:           -1,
		FilterMode:            "and",
		HTTPPort:              8080,
		LogLevel:              slog.LevelInfo,
		CommitInterval:        5 * time.Second,
		MaxBytes:              10 << 20, // 10 MiB
		SchemaRegistryTimeout: 10 * time.Second,
	}

	// Required: Kafka
	cfg.Brokers = splitTrim(requireEnv("KAFKA_BROKERS"), ",")
	cfg.InputTopic = requireEnv("KAFKA_INPUT_TOPIC")
	cfg.OutputTopic = requireEnv("KAFKA_OUTPUT_TOPIC")
	cfg.ConsumerGroup = requireEnv("KAFKA_CONSUMER_GROUP")

	// Required: Schema Registry
	cfg.SchemaRegistryURL = requireEnv("SCHEMA_REGISTRY_URL")
	cfg.SchemaRegistryUsername = os.Getenv("SCHEMA_REGISTRY_USERNAME")
	cfg.SchemaRegistryPassword = os.Getenv("SCHEMA_REGISTRY_PASSWORD")

	// Optional: start offset
	if v := os.Getenv("KAFKA_START_OFFSET"); v != "" {
		switch strings.ToLower(v) {
		case "latest", "newest":
			cfg.StartOffset = -1
		case "earliest", "oldest":
			cfg.StartOffset = -2
		default:
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("KAFKA_START_OFFSET: %w", err)
			}
			cfg.StartOffset = n
		}
	}

	// Optional: SASL
	cfg.SASLMechanism = strings.ToLower(os.Getenv("KAFKA_SASL_MECHANISM"))
	cfg.SASLUsername = os.Getenv("KAFKA_SASL_USERNAME")
	cfg.SASLPassword = os.Getenv("KAFKA_SASL_PASSWORD")

	// Optional: TLS
	if v := os.Getenv("KAFKA_TLS_ENABLED"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("KAFKA_TLS_ENABLED: %w", err)
		}
		cfg.TLSEnabled = b
	}

	// Filter rules: JSON array takes precedence, then single-rule shorthand
	if v := os.Getenv("FILTER_RULES"); v != "" {
		if err := json.Unmarshal([]byte(v), &cfg.FilterRules); err != nil {
			return nil, fmt.Errorf("FILTER_RULES invalid JSON: %w", err)
		}
	}
	if field := os.Getenv("FILTER_FIELD"); field != "" {
		cfg.FilterRules = append(cfg.FilterRules, FilterRule{
			Field: field,
			Op:    envOr("FILTER_OP", "eq"),
			Value: os.Getenv("FILTER_VALUE"),
		})
	}
	if v := os.Getenv("FILTER_MODE"); v != "" {
		cfg.FilterMode = strings.ToLower(v)
		if cfg.FilterMode != "and" && cfg.FilterMode != "or" {
			return nil, fmt.Errorf("FILTER_MODE must be 'and' or 'or', got %q", cfg.FilterMode)
		}
	}

	// Optional: HTTP port
	if v := os.Getenv("HTTP_PORT"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("HTTP_PORT: %w", err)
		}
		cfg.HTTPPort = n
	}

	// Optional: log level
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		switch strings.ToLower(v) {
		case "debug":
			cfg.LogLevel = slog.LevelDebug
		case "info":
			cfg.LogLevel = slog.LevelInfo
		case "warn":
			cfg.LogLevel = slog.LevelWarn
		case "error":
			cfg.LogLevel = slog.LevelError
		default:
			return nil, fmt.Errorf("LOG_LEVEL: unknown value %q", v)
		}
	}

	// Optional: tuning
	if v := os.Getenv("COMMIT_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("COMMIT_INTERVAL: %w", err)
		}
		cfg.CommitInterval = d
	}
	if v := os.Getenv("MAX_MESSAGE_BYTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("MAX_MESSAGE_BYTES: %w", err)
		}
		cfg.MaxBytes = n
	}

	return cfg, nil
}

func requireEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		fmt.Fprintf(os.Stderr, "required environment variable %s is not set\n", key)
		os.Exit(1)
	}
	return v
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func splitTrim(s, sep string) []string {
	parts := strings.Split(s, sep)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

# kafka-avro-filter

A Kafka consumer that reads Avro-encoded messages, applies configurable filter rules, and forwards matching messages to an output topic.

## What it does

```
[Kafka Input Topic] → [Avro Decoder] → [Filter Engine] → [Kafka Output Topic]
                              ↓                    ↓
                      [Schema Registry]    [Prometheus Metrics]
```

- **Consumes** Avro messages from a Kafka input topic
- **Decodes** messages using Confluent Schema Registry
- **Filters** messages based on field-level rules (e.g., `status == "active"`)
- **Forwards** matching messages to the output topic (preserves original Avro bytes)
- **Exposes** HTTP endpoints for health checks and metrics

## Quick Start

```bash
# Start the full stack (Kafka, Schema Registry, filter service)
docker compose up --build

# Check health
curl http://localhost:8080/healthz   # → "ok"
curl http://localhost:8080/readyz    # → "ready"
curl http://localhost:8080/metrics   # Prometheus metrics
```

## Configuration

All configuration is via environment variables.

### Required

| Variable | Description |
|----------|-------------|
| `KAFKA_BROKERS` | Kafka broker addresses (comma-separated) |
| `KAFKA_INPUT_TOPIC` | Topic to consume from |
| `KAFKA_OUTPUT_TOPIC` | Topic to produce to |
| `KAFKA_CONSUMER_GROUP` | Consumer group ID |
| `SCHEMA_REGISTRY_URL` | Schema Registry endpoint |

### Filter Rules

**Option A: Single rule shorthand**
```bash
FILTER_FIELD=status
FILTER_OP=eq
FILTER_VALUE=active
```

**Option B: Multiple rules (JSON)**
```bash
FILTER_RULES='[{"field":"status","op":"eq","value":"active"},{"field":"age","op":"gte","value":"18"}]'
FILTER_MODE=and  # "and" = all rules must match; "or" = any rule must match
```

### Optional

| Variable | Default | Description |
|----------|---------|-------------|
| `HTTP_PORT` | 8080 | HTTP server port |
| `LOG_LEVEL` | info | debug, info, warn, error |
| `KAFKA_START_OFFSET` | latest | latest, earliest, or numeric offset |
| `KAFKA_SASL_MECHANISM` | - | plain, scram-sha-256, scram-sha-512 |
| `KAFKA_SASL_USERNAME` | - | SASL username |
| `KAFKA_SASL_PASSWORD` | - | SASL password |
| `KAFKA_TLS_ENABLED` | false | Enable TLS |
| `COMMIT_INTERVAL` | 5s | Offset commit interval |
| `MAX_MESSAGE_BYTES` | 10485760 | Max message size (10 MiB) |

## Filter Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `eq` | Equals | `status eq "active"` |
| `ne` | Not equals | `status ne "deleted"` |
| `gt` | Greater than (numeric) | `age gt 21` |
| `gte` | Greater than or equal | `score gte 80` |
| `lt` | Less than | `price lt 100` |
| `lte` | Less than or equal | `qty lte 10` |
| `contains` | Substring | `name contains "foo"` |
| `not_contains` | No substring | `email not_contains "test"` |
| `prefix` | Starts with | `region prefix "us-"` |
| `suffix` | Ends with | `filename suffix ".json"` |
| `regex` | Regex match | `id regex "^user-"` |
| `exists` | Field present | `deleted exists` |
| `not_exists` | Field absent | `opt_out not_exists` |

Field paths use dot-notation for nested fields: `user.profile.status`

## HTTP Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /healthz` | Liveness probe (always 200 if process is alive) |
| `GET /readyz` | Readiness probe (200 once pipeline is running) |
| `GET /metrics` | Prometheus/OpenMetrics scrape endpoint |

## Metrics

- `messages_consumed_total` - Messages read from input
- `messages_forwarded_total` - Messages written to output
- `messages_filtered_total` - Messages dropped by filter
- `processing_errors_total` - Errors by type (decode, produce, commit)
- `processing_duration_seconds` - Message processing latency
- `consumer_lag` - Kafka consumer lag
- `schema_cache_hits_total` / `schema_cache_misses_total` - Schema cache efficiency

## Kubernetes Deployment

A Helm chart is not included. Deploy as a Deployment with:

```yaml
spec:
  containers:
  - name: kafka-avro-filter
    env:
    - name: KAFKA_BROKERS
      value: "kafka:29092"
    - name: KAFKA_INPUT_TOPIC
      value: "input-events"
    - name: KAFKA_OUTPUT_TOPIC
      value: "filtered-events"
    - name: KAFKA_CONSUMER_GROUP
      value: "avro-filter-group"
    - name: SCHEMA_REGISTRY_URL
      value: "http://schema-registry:8081"
    - name: FILTER_RULES
      value: '[{"field":"status","op":"eq","value":"active"}]'
    ports:
    - containerPort: 8080
    livenessProbe:
      httpGet:
        path: /healthz
        port: 8080
    readinessProbe:
      httpGet:
        path: /readyz
        port: 8080
```

Configure `KAFKA_SASL_*` and `KAFKA_TLS_ENABLED` if your Kafka cluster requires authentication.

## Development

```bash
# Build
go build -o bin/kafka-avro-filter ./cmd

# Run locally (requires Kafka + Schema Registry)
KAFKA_BROKERS=localhost:9092 \
KAFKA_INPUT_TOPIC=input \
KAFKA_OUTPUT_TOPIC=output \
KAFKA_CONSUMER_GROUP=test \
SCHEMA_REGISTRY_URL=http://localhost:8081 \
./bin/kafka-avro-filter
```
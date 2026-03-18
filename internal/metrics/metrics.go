// Package metrics defines all Prometheus metrics exposed by the service and
// wires them into a dedicated (non-default) registry.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const ns = "kafka_avro_filter"

// Metrics holds every instrumentation handle used across the service.
type Metrics struct {
	// Pipeline counters
	MessagesConsumed  prometheus.Counter
	MessagesForwarded prometheus.Counter
	MessagesFiltered  prometheus.Counter // dropped by filter
	ProcessingErrors  *prometheus.CounterVec

	// Latency
	ProcessingDuration prometheus.Histogram

	// Kafka state
	ConsumerLag *prometheus.GaugeVec // labels: topic

	// Schema registry
	SchemaCacheHits   prometheus.Counter
	SchemaCacheMisses prometheus.Counter
	SchemaErrors      prometheus.Counter

	// Registry used for /metrics scraping (not the default global one)
	Registry *prometheus.Registry
}

// New creates and registers all metrics, including Go runtime and process
// collectors for memory, GC, goroutine, and CPU statistics.
func New() *Metrics {
	reg := prometheus.NewRegistry()

	m := &Metrics{
		MessagesConsumed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Name:      "messages_consumed_total",
			Help:      "Total messages fetched from the input topic.",
		}),
		MessagesForwarded: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Name:      "messages_forwarded_total",
			Help:      "Total messages forwarded to the output topic.",
		}),
		MessagesFiltered: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Name:      "messages_filtered_total",
			Help:      "Total messages dropped because they did not match the filter.",
		}),
		ProcessingErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns,
			Name:      "processing_errors_total",
			Help:      "Total processing errors, labelled by error type (decode, schema, produce, commit).",
		}, []string{"type"}),
		ProcessingDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: ns,
			Name:      "processing_duration_seconds",
			Help:      "End-to-end per-message processing latency (fetch → commit).",
			Buckets:   prometheus.DefBuckets,
		}),
		ConsumerLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: ns,
			Name:      "consumer_lag",
			Help:      "Approximate consumer lag (messages behind high-water mark) for the reader.",
		}, []string{"topic"}),
		SchemaCacheHits: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Name:      "schema_cache_hits_total",
			Help:      "Schema lookups served from the local in-memory cache.",
		}),
		SchemaCacheMisses: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Name:      "schema_cache_misses_total",
			Help:      "Schema lookups that required a remote Schema Registry fetch.",
		}),
		SchemaErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns,
			Name:      "schema_errors_total",
			Help:      "Failed Schema Registry fetches.",
		}),
		Registry: reg,
	}

	reg.MustRegister(
		m.MessagesConsumed,
		m.MessagesForwarded,
		m.MessagesFiltered,
		m.ProcessingErrors,
		m.ProcessingDuration,
		m.ConsumerLag,
		m.SchemaCacheHits,
		m.SchemaCacheMisses,
		m.SchemaErrors,
		// Go runtime: goroutines, GC pause, heap, stack, …
		collectors.NewGoCollector(),
		// OS process: CPU time, open FDs, resident memory, …
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	return m
}

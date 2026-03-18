// Package pipeline wires together the Kafka consumer, Avro decoder, filter
// engine, and Kafka producer into a single processing loop.
//
// Delivery semantics: at-least-once.  Offset commit happens only after the
// message has been successfully written to the output topic (or intentionally
// dropped by the filter).  A decode or produce error causes the offset to be
// left uncommitted; the message will be re-delivered after a consumer restart.
package pipeline

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"

	avrocodec "kafka-avro-filter/internal/avro"
	"kafka-avro-filter/internal/config"
	"kafka-avro-filter/internal/filter"
	"kafka-avro-filter/internal/metrics"
	"kafka-avro-filter/internal/registry"
)

// Pipeline is the main processing unit.  Call Run to start; it blocks until
// ctx is cancelled or a fatal error occurs.
type Pipeline struct {
	cfg    *config.Config
	reader *kafka.Reader
	writer *kafka.Writer
	codec  *avrocodec.Codec
	filter *filter.Engine
	met    *metrics.Metrics

	// ready transitions to true once the consumer loop is running.
	ready atomic.Bool
}

// New builds a Pipeline from the supplied configuration.
func New(cfg *config.Config, met *metrics.Metrics) (*Pipeline, error) {
	f, err := filter.New(cfg.FilterRules, cfg.FilterMode)
	if err != nil {
		return nil, fmt.Errorf("compile filter rules: %w", err)
	}

	reg := registry.New(
		cfg.SchemaRegistryURL,
		cfg.SchemaRegistryUsername,
		cfg.SchemaRegistryPassword,
		cfg.SchemaRegistryTimeout,
	)
	codec := avrocodec.New(reg)

	dialer, transport, err := buildKafkaAuth(cfg)
	if err != nil {
		return nil, fmt.Errorf("kafka auth: %w", err)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.InputTopic,
		GroupID:        cfg.ConsumerGroup,
		StartOffset:    cfg.StartOffset,
		MinBytes:       1,
		MaxBytes:       cfg.MaxBytes,
		CommitInterval: cfg.CommitInterval,
		// Log at debug level to avoid noise in production
		Logger:      kafka.LoggerFunc(func(msg string, a ...interface{}) { slog.Debug(msg, a...) }),
		ErrorLogger: kafka.LoggerFunc(func(msg string, a ...interface{}) { slog.Error(msg, a...) }),
		Dialer:      dialer,
	})

	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.OutputTopic,
		Balancer:     &kafka.LeastBytes{},
		Async:        false,
		RequiredAcks: kafka.RequireOne,
		Compression:  kafka.Snappy,
		Transport:    transport,
		Logger:       kafka.LoggerFunc(func(msg string, a ...interface{}) { slog.Debug(msg, a...) }),
		ErrorLogger:  kafka.LoggerFunc(func(msg string, a ...interface{}) { slog.Error(msg, a...) }),
	}

	return &Pipeline{
		cfg:    cfg,
		reader: reader,
		writer: writer,
		codec:  codec,
		filter: f,
		met:    met,
	}, nil
}

// Run starts the consumer loop and blocks until ctx is done or a fatal error
// occurs.  It always closes the reader and writer before returning.
func (p *Pipeline) Run(ctx context.Context) error {
	defer func() {
		p.ready.Store(false)
		if err := p.writer.Close(); err != nil {
			slog.Warn("writer close error", "error", err)
		}
		if err := p.reader.Close(); err != nil {
			slog.Warn("reader close error", "error", err)
		}
	}()

	p.ready.Store(true)
	slog.Info("pipeline running",
		"input_topic", p.cfg.InputTopic,
		"output_topic", p.cfg.OutputTopic,
		"consumer_group", p.cfg.ConsumerGroup,
		"filter_rules", len(p.cfg.FilterRules),
		"filter_mode", p.cfg.FilterMode,
	)

	for {
		msg, err := p.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				slog.Info("pipeline: context cancelled, shutting down")
				return nil
			}
			return fmt.Errorf("fetch message: %w", err)
		}

		start := time.Now()
		p.met.MessagesConsumed.Inc()

		if err := p.process(ctx, msg); err != nil {
			slog.Error("message processing failed",
				"topic", msg.Topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"error", err,
			)
			// Do not commit; the message will be reprocessed after restart.
		}

		p.met.ProcessingDuration.Observe(time.Since(start).Seconds())

		// Update lag metric from reader stats (approximate, aggregate across
		// assigned partitions).
		if lag := p.reader.Stats().Lag; lag >= 0 {
			p.met.ConsumerLag.WithLabelValues(p.cfg.InputTopic).Set(float64(lag))
		}
	}
}

// process decodes, filters, and optionally forwards a single message.
func (p *Pipeline) process(ctx context.Context, msg kafka.Message) error {
	result, err := p.codec.Decode(msg.Value)
	if err != nil {
		p.met.ProcessingErrors.WithLabelValues("decode").Inc()
		return fmt.Errorf("decode (partition=%d offset=%d): %w",
			msg.Partition, msg.Offset, err)
	}

	// Track schema cache efficiency
	if result.CacheHit {
		p.met.SchemaCacheHits.Inc()
	} else {
		p.met.SchemaCacheMisses.Inc()
	}

	if !p.filter.Match(result.Record) {
		p.met.MessagesFiltered.Inc()
		slog.Debug("message filtered out",
			"partition", strconv.Itoa(msg.Partition),
			"offset", strconv.FormatInt(msg.Offset, 10),
		)
		return p.commit(ctx, msg)
	}

	// Forward the original raw bytes unchanged – no re-encoding, no precision
	// loss, no schema compatibility concerns.
	out := kafka.Message{
		Key:     msg.Key,
		Value:   msg.Value, // original Confluent wire-format bytes
		Headers: msg.Headers,
	}
	if err := p.writer.WriteMessages(ctx, out); err != nil {
		p.met.ProcessingErrors.WithLabelValues("produce").Inc()
		return fmt.Errorf("write to output topic: %w", err)
	}

	p.met.MessagesForwarded.Inc()
	return p.commit(ctx, msg)
}

func (p *Pipeline) commit(ctx context.Context, msg kafka.Message) error {
	if err := p.reader.CommitMessages(ctx, msg); err != nil {
		p.met.ProcessingErrors.WithLabelValues("commit").Inc()
		return fmt.Errorf("commit offset: %w", err)
	}
	return nil
}

// IsReady reports whether the processing loop is active (used by /readyz).
func (p *Pipeline) IsReady() bool {
	return p.ready.Load()
}

// --------------------------------------------------------------------------
// Kafka auth helpers
// --------------------------------------------------------------------------

// buildKafkaAuth returns a Dialer (for the consumer) and Transport (for the
// producer) configured with the requested SASL mechanism and optional TLS.
func buildKafkaAuth(cfg *config.Config) (*kafka.Dialer, kafka.RoundTripper, error) {
	var tlsCfg *tls.Config
	if cfg.TLSEnabled {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	dialer := &kafka.Dialer{
		Timeout:   10 * time.Second,
		DualStack: true,
		TLS:       tlsCfg,
	}
	transport := &kafka.Transport{TLS: tlsCfg}

	if cfg.SASLMechanism == "" {
		return dialer, transport, nil
	}

	switch cfg.SASLMechanism {
	case "plain":
		m := plain.Mechanism{
			Username: cfg.SASLUsername,
			Password: cfg.SASLPassword,
		}
		dialer.SASLMechanism = m
		transport.SASL = m

	case "scram-sha-256":
		m, err := scram.Mechanism(scram.SHA256, cfg.SASLUsername, cfg.SASLPassword)
		if err != nil {
			return nil, nil, fmt.Errorf("scram-sha-256: %w", err)
		}
		dialer.SASLMechanism = m
		transport.SASL = m

	case "scram-sha-512":
		m, err := scram.Mechanism(scram.SHA512, cfg.SASLUsername, cfg.SASLPassword)
		if err != nil {
			return nil, nil, fmt.Errorf("scram-sha-512: %w", err)
		}
		dialer.SASLMechanism = m
		transport.SASL = m

	default:
		return nil, nil, fmt.Errorf("unsupported SASL mechanism %q (use plain, scram-sha-256, scram-sha-512)", cfg.SASLMechanism)
	}

	return dialer, transport, nil
}

/// All Prometheus metrics exposed by the service, wired into a dedicated
/// (non-default) registry so nothing leaks into the global default registry.
use anyhow::Result;
use prometheus::{
    exponential_buckets, GaugeVec, Histogram, HistogramOpts, IntCounter, IntCounterVec, Opts,
    Registry,
};

const NS: &str = "kafka_avro_filter";

pub struct Metrics {
    // Pipeline counters
    pub messages_consumed: IntCounter,
    pub messages_forwarded: IntCounter,
    pub messages_filtered: IntCounter,
    pub processing_errors: IntCounterVec,

    // Latency
    pub processing_duration: Histogram,

    // Kafka consumer state
    pub consumer_lag: GaugeVec,

    // Schema Registry
    pub schema_cache_hits: IntCounter,
    pub schema_cache_misses: IntCounter,
    pub schema_errors: IntCounter,

    pub registry: Registry,
}

impl Metrics {
    pub fn new() -> Result<Self> {
        let registry = Registry::new();

        macro_rules! counter {
            ($name:expr, $help:expr) => {
                IntCounter::with_opts(Opts::new($name, $help))?
            };
        }

        let messages_consumed =
            counter!(format!("{NS}_messages_consumed_total"), "Total messages fetched from the input topic.");
        let messages_forwarded =
            counter!(format!("{NS}_messages_forwarded_total"), "Total messages forwarded to the output topic.");
        let messages_filtered =
            counter!(format!("{NS}_messages_filtered_total"), "Total messages dropped because they did not match the filter.");
        let schema_cache_hits =
            counter!(format!("{NS}_schema_cache_hits_total"), "Schema lookups served from the local in-memory cache.");
        let schema_cache_misses =
            counter!(format!("{NS}_schema_cache_misses_total"), "Schema lookups that required a remote Schema Registry fetch.");
        let schema_errors =
            counter!(format!("{NS}_schema_errors_total"), "Failed Schema Registry fetches.");

        let processing_errors = IntCounterVec::new(
            Opts::new(
                format!("{NS}_processing_errors_total"),
                "Total processing errors, labelled by error type (decode, schema, produce, commit).",
            ),
            &["type"],
        )?;

        // Buckets matching Prometheus defaults: 5ms … 10s.
        let buckets = exponential_buckets(0.005, 2.0, 12)?;
        let processing_duration = Histogram::with_opts(
            HistogramOpts::new(
                format!("{NS}_processing_duration_seconds"),
                "End-to-end per-message processing latency (fetch → commit).",
            )
            .buckets(buckets),
        )?;

        let consumer_lag = GaugeVec::new(
            Opts::new(
                format!("{NS}_consumer_lag"),
                "Approximate consumer lag (messages behind high-water mark).",
            ),
            &["topic"],
        )?;

        registry.register(Box::new(messages_consumed.clone()))?;
        registry.register(Box::new(messages_forwarded.clone()))?;
        registry.register(Box::new(messages_filtered.clone()))?;
        registry.register(Box::new(processing_errors.clone()))?;
        registry.register(Box::new(processing_duration.clone()))?;
        registry.register(Box::new(consumer_lag.clone()))?;
        registry.register(Box::new(schema_cache_hits.clone()))?;
        registry.register(Box::new(schema_cache_misses.clone()))?;
        registry.register(Box::new(schema_errors.clone()))?;

        Ok(Self {
            messages_consumed,
            messages_forwarded,
            messages_filtered,
            processing_errors,
            processing_duration,
            consumer_lag,
            schema_cache_hits,
            schema_cache_misses,
            schema_errors,
            registry,
        })
    }
}

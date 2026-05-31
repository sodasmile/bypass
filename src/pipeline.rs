/// Wires together the Kafka consumer, Avro decoder, filter engine, and Kafka
/// producer into a single async processing loop.
///
/// Delivery semantics: at-least-once.  Offset commit happens only after the
/// message has been successfully written to the output topic (or intentionally
/// dropped by the filter).  A decode or produce error leaves the offset
/// uncommitted; the message will be re-delivered after a consumer restart.
use std::{
    sync::{atomic::AtomicBool, Arc},
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use rdkafka::{
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::{Header, Headers, Message, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
    ClientConfig,
};
use tracing::{debug, error, info, warn};

use crate::{
    avro_codec::Codec,
    config::{Config, SaslMechanism, StartOffset},
    filter::Engine,
    metrics::Metrics,
    registry::Client as RegistryClient,
};

pub struct Pipeline {
    cfg: Arc<Config>,
    consumer: Arc<StreamConsumer>,
    producer: FutureProducer,
    codec: Arc<Codec>,
    filter: Engine,
    met: Arc<Metrics>,
    /// Set to true once the consumer loop is running (used by /readyz).
    pub ready: Arc<AtomicBool>,
}

impl Pipeline {
    pub fn new(cfg: Arc<Config>, met: Arc<Metrics>) -> Result<Self> {
        let filter = Engine::new(cfg.filter_rules.clone(), cfg.filter_mode.clone())
            .context("compile filter rules")?;

        let reg = Arc::new(RegistryClient::new(
            cfg.schema_registry_url.clone(),
            cfg.schema_registry_username.clone(),
            cfg.schema_registry_password.clone(),
            cfg.schema_registry_timeout,
        ));
        let codec = Arc::new(Codec::new(reg));

        let consumer: StreamConsumer = build_consumer_config(&cfg)
            .context("build consumer config")?
            .create()
            .context("create kafka consumer")?;

        consumer
            .subscribe(&[cfg.input_topic.as_str()])
            .context("subscribe to input topic")?;

        let producer: FutureProducer = build_producer_config(&cfg)
            .context("build producer config")?
            .create()
            .context("create kafka producer")?;

        Ok(Self {
            cfg,
            consumer: Arc::new(consumer),
            producer,
            codec,
            filter,
            met,
            ready: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Runs the consumer loop.  Blocks until `shutdown` is triggered or a
    /// fatal error occurs.  Always returns – callers should await the returned
    /// future inside a task and check the result.
    pub async fn run(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) -> Result<()> {
        self.ready
            .store(true, std::sync::atomic::Ordering::Relaxed);

        info!(
            input_topic = %self.cfg.input_topic,
            output_topic = %self.cfg.output_topic,
            consumer_group = %self.cfg.consumer_group,
            filter_rules = self.cfg.filter_rules.len(),
            filter_mode = ?self.cfg.filter_mode,
            "pipeline running"
        );

        // Spawn a background task that updates the consumer-lag gauge every 5 s.
        let lag_consumer = Arc::clone(&self.consumer);
        let lag_met = Arc::clone(&self.met);
        let lag_topic = self.cfg.input_topic.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                update_consumer_lag(&lag_consumer, &lag_topic, &lag_met).await;
            }
        });

        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        info!("pipeline: shutdown signal received");
                        break;
                    }
                }
                msg = self.consumer.recv() => {
                    let msg = match msg {
                        Ok(m) => m,
                        Err(e) => {
                            error!(error = %e, "kafka consumer error");
                            continue;
                        }
                    };

                    let start = Instant::now();
                    self.met.messages_consumed.inc();

                    if let Err(e) = self.process(&msg).await {
                        error!(
                            topic = msg.topic(),
                            partition = msg.partition(),
                            offset = msg.offset(),
                            error = %e,
                            "message processing failed – offset not committed, will retry"
                        );
                    }

                    self.met
                        .processing_duration
                        .observe(start.elapsed().as_secs_f64());
                }
            }
        }

        self.ready
            .store(false, std::sync::atomic::Ordering::Relaxed);
        info!("pipeline stopped");
        Ok(())
    }

    async fn process(&self, msg: &rdkafka::message::BorrowedMessage<'_>) -> Result<()> {
        let payload = msg.payload().unwrap_or_default();

        let result = self.codec.decode(payload).await;
        let result = match result {
            Ok(r) => r,
            Err(e) => {
                self.met.processing_errors.with_label_values(&["decode"]).inc();
                return Err(e.context("decode"));
            }
        };

        if result.cache_hit {
            self.met.schema_cache_hits.inc();
        } else {
            self.met.schema_cache_misses.inc();
        }

        if !self.filter.matches(&result.record) {
            self.met.messages_filtered.inc();
            debug!(
                partition = msg.partition(),
                offset = msg.offset(),
                "message filtered out"
            );
            return self.commit(msg).await;
        }

        // Forward the original raw bytes unchanged – no re-encoding, no
        // precision loss, no schema compatibility concerns.
        let key = msg.key().unwrap_or_default();
        let headers = copy_headers(msg.headers());

        let mut record = FutureRecord::to(&self.cfg.output_topic)
            .payload(payload)
            .key(key);
        if let Some(h) = headers.as_ref() {
            record = record.headers(h.clone());
        }

        if let Err((e, _)) = self.producer.send(record, Duration::ZERO).await {
            self.met.processing_errors.with_label_values(&["produce"]).inc();
            return Err(anyhow::anyhow!("write to output topic: {e}"));
        }

        self.met.messages_forwarded.inc();
        self.commit(msg).await
    }

    async fn commit(&self, msg: &rdkafka::message::BorrowedMessage<'_>) -> Result<()> {
        self.consumer
            .commit_message(msg, CommitMode::Async)
            .map_err(|e| {
                self.met.processing_errors.with_label_values(&["commit"]).inc();
                anyhow::anyhow!("commit offset: {e}")
            })
    }
}

// ---------------------------------------------------------------------------
// Kafka client config helpers
// ---------------------------------------------------------------------------

fn build_consumer_config(cfg: &Config) -> Result<ClientConfig> {
    let mut c = base_config(cfg)?;
    c.set("group.id", &cfg.consumer_group);
    c.set("enable.auto.commit", "false");
    c.set("enable.auto.offset.store", "false");
    c.set(
        "auto.offset.reset",
        match cfg.start_offset {
            StartOffset::Latest => "latest",
            StartOffset::Earliest | StartOffset::Offset(_) => "earliest",
        },
    );
    c.set(
        "fetch.message.max.bytes",
        cfg.max_bytes.to_string(),
    );
    // Minimum fetch size of 1 byte so we don't wait unnecessarily.
    c.set("fetch.min.bytes", "1");
    Ok(c)
}

fn build_producer_config(cfg: &Config) -> Result<ClientConfig> {
    let mut c = base_config(cfg)?;
    c.set("compression.type", "snappy");
    c.set("acks", "1");
    // Deliver timeout: 30 s.
    c.set("message.timeout.ms", "30000");
    Ok(c)
}

fn base_config(cfg: &Config) -> Result<ClientConfig> {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", cfg.brokers.join(","));

    // Determine security protocol.
    let has_sasl = cfg.sasl_mechanism.is_some();
    let protocol = match (has_sasl, cfg.tls_enabled) {
        (false, false) => "plaintext",
        (false, true) => "ssl",
        (true, false) => "sasl_plaintext",
        (true, true) => "sasl_ssl",
    };
    c.set("security.protocol", protocol);

    if let Some(mech) = &cfg.sasl_mechanism {
        let (mech_name, user, pass) = match mech {
            SaslMechanism::Plain => (
                "PLAIN",
                cfg.sasl_username.as_deref().unwrap_or(""),
                cfg.sasl_password.as_deref().unwrap_or(""),
            ),
            SaslMechanism::ScramSha256 => (
                "SCRAM-SHA-256",
                cfg.sasl_username.as_deref().unwrap_or(""),
                cfg.sasl_password.as_deref().unwrap_or(""),
            ),
            SaslMechanism::ScramSha512 => (
                "SCRAM-SHA-512",
                cfg.sasl_username.as_deref().unwrap_or(""),
                cfg.sasl_password.as_deref().unwrap_or(""),
            ),
        };
        c.set("sasl.mechanism", mech_name);
        c.set("sasl.username", user);
        c.set("sasl.password", pass);
    }

    Ok(c)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn copy_headers(borrowed: Option<&rdkafka::message::BorrowedHeaders>) -> Option<OwnedHeaders> {
    let h = borrowed?;
    let mut owned = OwnedHeaders::new_with_capacity(h.count());
    for i in 0..h.count() {
        let header = h.get(i);
        owned = owned.insert(Header {
            key: header.key,
            value: header.value,
        });
    }
    Some(owned)
}

async fn update_consumer_lag(
    consumer: &StreamConsumer,
    topic: &str,
    met: &Metrics,
) {
    let assignment = match consumer.assignment() {
        Ok(a) => a,
        Err(e) => {
            debug!(error = %e, "could not get consumer assignment for lag metric");
            return;
        }
    };

    let topic_owned = topic.to_string();
    let consumer_ref: &StreamConsumer = consumer;

    // fetch_watermarks is blocking so we run it on the blocking thread pool.
    let mut total_lag: i64 = 0;
    for elem in assignment.elements() {
        let partition = elem.partition();
        let t = elem.topic().to_string();

        // Use a short timeout; watermarks are often cached inside librdkafka.
        let wm_result = tokio::task::spawn_blocking({
            // SAFETY: consumer lives for the duration of the program (Arc in
            // Pipeline).  We cannot easily pass an Arc here without significant
            // restructuring, so we use a raw pointer trick with a short-lived
            // blocking call that completes well within the consumer's lifetime.
            // This is safe because the blocking task completes before this async
            // function returns.
            let consumer_ptr = consumer_ref as *const StreamConsumer as usize;
            let t2 = t.clone();
            move || {
                // SAFETY: the pointer is valid for the duration of this task.
                let c = unsafe { &*(consumer_ptr as *const StreamConsumer) };
                c.fetch_watermarks(&t2, partition, Duration::from_millis(200))
            }
        })
        .await;

        match wm_result {
            Ok(Ok((_, high))) => {
                // position() gives the next offset to be fetched; lag = high − position.
                if let Ok(pos_tpl) = consumer.position() {
                    if let Some(elem_pos) = pos_tpl.find_partition(&t, partition) {
                        if let Some(pos) = elem_pos.offset().to_raw() {
                            total_lag += (high - pos).max(0);
                        }
                    }
                }
            }
            _ => {} // best-effort; skip on error
        }
    }

    met.consumer_lag
        .with_label_values(&[&topic_owned])
        .set(total_lag as f64);
}

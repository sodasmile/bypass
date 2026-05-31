use std::{env, time::Duration};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct FilterRule {
    pub field: String,
    pub op: String,
    #[serde(default)]
    pub value: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum StartOffset {
    Latest,
    Earliest,
    Offset(i64),
}

#[derive(Debug, Clone, PartialEq)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FilterMode {
    And,
    Or,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub brokers: Vec<String>,
    pub input_topic: String,
    pub output_topic: String,
    pub consumer_group: String,
    pub start_offset: StartOffset,

    pub sasl_mechanism: Option<SaslMechanism>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    pub tls_enabled: bool,

    pub schema_registry_url: String,
    pub schema_registry_username: Option<String>,
    pub schema_registry_password: Option<String>,
    pub schema_registry_timeout: Duration,

    pub filter_rules: Vec<FilterRule>,
    pub filter_mode: FilterMode,

    pub http_port: u16,
    pub log_level: String,
    pub commit_interval: Duration,
    pub max_bytes: usize,
}

fn require_env(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("required environment variable {key} is not set"))
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

pub fn load() -> Result<Config> {
    let brokers = require_env("KAFKA_BROKERS")?
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();

    let input_topic = require_env("KAFKA_INPUT_TOPIC")?;
    let output_topic = require_env("KAFKA_OUTPUT_TOPIC")?;
    let consumer_group = require_env("KAFKA_CONSUMER_GROUP")?;
    let schema_registry_url = require_env("SCHEMA_REGISTRY_URL")?;

    let schema_registry_username = env::var("SCHEMA_REGISTRY_USERNAME").ok();
    let schema_registry_password = env::var("SCHEMA_REGISTRY_PASSWORD").ok();

    let start_offset = match env::var("KAFKA_START_OFFSET").ok().as_deref() {
        None | Some("latest") | Some("newest") | Some("") => StartOffset::Latest,
        Some("earliest") | Some("oldest") => StartOffset::Earliest,
        Some(v) => StartOffset::Offset(
            v.parse::<i64>()
                .with_context(|| format!("KAFKA_START_OFFSET: invalid value {v:?}"))?,
        ),
    };

    let sasl_mechanism = match env::var("KAFKA_SASL_MECHANISM")
        .ok()
        .as_deref()
        .map(str::to_lowercase)
        .as_deref()
    {
        Some("plain") => Some(SaslMechanism::Plain),
        Some("scram-sha-256") => Some(SaslMechanism::ScramSha256),
        Some("scram-sha-512") => Some(SaslMechanism::ScramSha512),
        Some("") | None => None,
        Some(v) => bail!(
            "unsupported SASL mechanism {v:?} (use plain, scram-sha-256, scram-sha-512)"
        ),
    };

    let sasl_username = env::var("KAFKA_SASL_USERNAME").ok();
    let sasl_password = env::var("KAFKA_SASL_PASSWORD").ok();

    let tls_enabled = match env::var("KAFKA_TLS_ENABLED").ok().as_deref() {
        Some(v) => v
            .parse::<bool>()
            .with_context(|| format!("KAFKA_TLS_ENABLED: invalid bool {v:?}"))?,
        None => false,
    };

    let mut filter_rules: Vec<FilterRule> = Vec::new();
    if let Ok(v) = env::var("FILTER_RULES") {
        if !v.is_empty() {
            filter_rules =
                serde_json::from_str(&v).context("FILTER_RULES: invalid JSON")?;
        }
    }
    if let Ok(field) = env::var("FILTER_FIELD") {
        if !field.is_empty() {
            filter_rules.push(FilterRule {
                field,
                op: env_or("FILTER_OP", "eq"),
                value: env::var("FILTER_VALUE").unwrap_or_default(),
            });
        }
    }

    let filter_mode = match env::var("FILTER_MODE")
        .ok()
        .as_deref()
        .map(str::to_lowercase)
        .as_deref()
    {
        None | Some("and") | Some("") => FilterMode::And,
        Some("or") => FilterMode::Or,
        Some(v) => bail!("FILTER_MODE must be 'and' or 'or', got {v:?}"),
    };

    let http_port = env::var("HTTP_PORT")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|v| {
            v.parse::<u16>()
                .with_context(|| format!("HTTP_PORT: invalid value {v:?}"))
        })
        .transpose()?
        .unwrap_or(8080);

    let log_level = env::var("LOG_LEVEL")
        .unwrap_or_else(|_| "info".to_string())
        .to_lowercase();

    let commit_interval = env::var("COMMIT_INTERVAL")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|v| {
            parse_duration(&v)
                .with_context(|| format!("COMMIT_INTERVAL: invalid duration {v:?}"))
        })
        .transpose()?
        .unwrap_or(Duration::from_secs(5));

    let max_bytes = env::var("MAX_MESSAGE_BYTES")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|v| {
            v.parse::<usize>()
                .with_context(|| format!("MAX_MESSAGE_BYTES: invalid value {v:?}"))
        })
        .transpose()?
        .unwrap_or(10 * 1024 * 1024); // 10 MiB

    Ok(Config {
        brokers,
        input_topic,
        output_topic,
        consumer_group,
        start_offset,
        sasl_mechanism,
        sasl_username,
        sasl_password,
        tls_enabled,
        schema_registry_url,
        schema_registry_username,
        schema_registry_password,
        schema_registry_timeout: Duration::from_secs(10),
        filter_rules,
        filter_mode,
        http_port,
        log_level,
        commit_interval,
        max_bytes,
    })
}

fn parse_duration(s: &str) -> Result<Duration> {
    if let Some(ms) = s.strip_suffix("ms") {
        return Ok(Duration::from_millis(ms.parse()?));
    }
    if let Some(v) = s.strip_suffix('s') {
        return Ok(Duration::from_secs_f64(v.parse()?));
    }
    if let Some(v) = s.strip_suffix('m') {
        return Ok(Duration::from_secs(v.parse::<u64>()? * 60));
    }
    if let Some(v) = s.strip_suffix('h') {
        return Ok(Duration::from_secs(v.parse::<u64>()? * 3600));
    }
    bail!("unsupported duration format {s:?} (use e.g. 5s, 500ms, 1m)")
}

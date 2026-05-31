/// Confluent Schema Registry client with in-memory caching.
/// All methods are safe for concurrent use.
use std::{collections::HashMap, sync::RwLock, time::Duration};

use anyhow::{bail, Context, Result};

/// Magic byte that begins every Confluent wire-format message.
pub const MAGIC_BYTE: u8 = 0x00;

pub struct Client {
    base_url: String,
    username: Option<String>,
    password: Option<String>,
    http: reqwest::Client,
    cache: RwLock<HashMap<i32, String>>,
}

impl Client {
    pub fn new(
        base_url: String,
        username: Option<String>,
        password: Option<String>,
        timeout: Duration,
    ) -> Self {
        let http = reqwest::ClientBuilder::new()
            .timeout(timeout)
            .build()
            .expect("failed to build HTTP client");

        Self {
            base_url,
            username,
            password,
            http,
            cache: RwLock::new(HashMap::new()),
        }
    }

    /// Returns the raw Avro schema JSON for the given schema ID.
    /// The second return value is true when served from cache.
    pub async fn get_schema(&self, id: i32) -> Result<(String, bool)> {
        // Fast path: cache hit.
        {
            let cache = self.cache.read().unwrap();
            if let Some(schema) = cache.get(&id) {
                return Ok((schema.clone(), true));
            }
        }

        // Slow path: remote fetch then cache.
        let schema = self.fetch_schema(id).await?;
        {
            let mut cache = self.cache.write().unwrap();
            cache.insert(id, schema.clone());
        }
        Ok((schema, false))
    }

    async fn fetch_schema(&self, id: i32) -> Result<String> {
        let url = format!("{}/schemas/ids/{}", self.base_url, id);
        let mut req = self
            .http
            .get(&url)
            .header("Accept", "application/vnd.schemaregistry.v1+json");

        if let (Some(u), Some(p)) = (self.username.as_deref(), self.password.as_deref()) {
            req = req.basic_auth(u, Some(p));
        }

        let resp = req.send().await.context("schema registry request")?;
        let status = resp.status();
        // Limit response body to 1 MiB.
        let body = resp
            .bytes()
            .await
            .context("read response body")?;
        if body.len() > 1 << 20 {
            bail!("schema registry response too large (>1 MiB)");
        }
        let body_str = std::str::from_utf8(&body).context("response not UTF-8")?;

        if !status.is_success() {
            bail!("schema registry HTTP {}: {}", status, body_str);
        }

        #[derive(serde::Deserialize)]
        struct Resp {
            schema: String,
        }
        let parsed: Resp =
            serde_json::from_str(body_str).context("decode schema registry response")?;
        Ok(parsed.schema)
    }
}

/// Splits a Confluent wire-format payload into (schemaID, avroBinary).
///
/// Wire format: `0x00 | schemaID (4 bytes big-endian) | avro binary`
pub fn parse_wire_format(b: &[u8]) -> Result<(i32, &[u8])> {
    if b.len() < 5 {
        bail!("payload too short ({} bytes)", b.len());
    }
    if b[0] != MAGIC_BYTE {
        bail!("invalid magic byte 0x{:02x} (expected 0x00)", b[0]);
    }
    let schema_id = i32::from_be_bytes([b[1], b[2], b[3], b[4]]);
    Ok((schema_id, &b[5..]))
}

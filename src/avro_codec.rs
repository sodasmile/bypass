/// Decodes Confluent wire-format Avro messages into `serde_json::Value` for
/// inspection by the filter engine.  Parsed schemas are cached so each unique
/// schema ID pays the parse cost only once.
use std::{collections::HashMap, io::Cursor, sync::Arc, sync::RwLock};

use anyhow::{Context, Result};
use apache_avro::Schema;

use crate::registry::{parse_wire_format, Client};

pub struct DecodeResult {
    pub record: serde_json::Value,
    pub schema_id: i32,
    /// True when the schema was already in the local cache.
    pub cache_hit: bool,
}

pub struct Codec {
    reg: Arc<Client>,
    schemas: RwLock<HashMap<i32, Schema>>,
}

impl Codec {
    pub fn new(reg: Arc<Client>) -> Self {
        Self {
            reg,
            schemas: RwLock::new(HashMap::new()),
        }
    }

    /// Decodes a Confluent wire-format Avro message.
    ///
    /// Only the schema ID and Avro binary portion are used for decoding; the
    /// original raw bytes are forwarded unchanged when the message passes the
    /// filter, so no re-encoding is ever needed.
    pub async fn decode(&self, raw: &[u8]) -> Result<DecodeResult> {
        let (schema_id, payload) = parse_wire_format(raw).context("wire format")?;

        let (schema, cache_hit) = self
            .get_schema(schema_id)
            .await
            .with_context(|| format!("schema {schema_id}"))?;

        let record: serde_json::Value =
            apache_avro::from_avro_datum(&schema, &mut Cursor::new(payload), None)
                .context("avro decode")?;

        Ok(DecodeResult {
            record,
            schema_id,
            cache_hit,
        })
    }

    async fn get_schema(&self, id: i32) -> Result<(Schema, bool)> {
        // Fast path: local parsed-schema cache.
        {
            let schemas = self.schemas.read().unwrap();
            if let Some(s) = schemas.get(&id) {
                return Ok((s.clone(), true));
            }
        }

        // Fetch raw JSON schema from registry (registry has its own cache).
        let (raw_schema, reg_cache_hit) = self.reg.get_schema(id).await?;

        let schema = Schema::parse_str(&raw_schema).context("parse avro schema")?;

        {
            let mut schemas = self.schemas.write().unwrap();
            schemas.insert(id, schema.clone());
        }

        // cache_hit means the raw bytes came from the registry cache, not the
        // network; our parsed-schema cache is a superset of that.
        Ok((schema, reg_cache_hit))
    }
}

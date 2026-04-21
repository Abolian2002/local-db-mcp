use rmcp::Json;

use crate::{
    error::AppError,
    guards::limits::effective_limit,
    server::LocalDbServer,
    types::{Envelope, Limits, RedisKeyList, RedisKeyMeta, single_json_data},
};

impl LocalDbServer {
    pub async fn list_redis_keys_payload(
        &self,
        target: &str,
        pattern: &str,
        limit: Option<usize>,
    ) -> Result<Json<Envelope<RedisKeyList>>, AppError> {
        let safe_limit =
            effective_limit(limit, self.runtime_limits().key_limit, self.max_key_limit())?;
        let adapter = self.redis_target(target)?;
        let keys = self
            .with_timeout("list_redis_keys", adapter.list_keys(pattern, safe_limit))
            .await?;
        let meta = crate::types::ResponseMeta::new(keys.len());
        Ok(Json(Envelope::ok(
            target.to_string(),
            RedisKeyList { keys },
            meta,
        )))
    }

    pub async fn redis_key_meta_payload(
        &self,
        target: &str,
        key: &str,
    ) -> Result<Json<Envelope<RedisKeyMeta>>, AppError> {
        let adapter = self.redis_target(target)?;
        let meta_value = self
            .with_timeout("redis_key_meta", adapter.key_meta(key))
            .await?;
        let meta = crate::types::ResponseMeta::new(1);
        Ok(Json(Envelope::ok(target.to_string(), meta_value, meta)))
    }

    pub async fn read_redis_key_payload(
        &self,
        target: &str,
        key: &str,
    ) -> Result<Json<Envelope<crate::types::RedisValueData>>, AppError> {
        let adapter = self.redis_target(target)?;
        let limits = Limits {
            row_limit: self.runtime_limits().row_limit,
            key_limit: self.runtime_limits().key_limit,
            value_chars: self.runtime_limits().value_chars,
        };
        let read = self
            .with_timeout(
                "read_redis_key",
                adapter.read_key(key, limits.key_limit, limits.value_chars),
            )
            .await?;
        let (trimmed_value, mut meta) = single_json_data(read.data.value.clone(), &limits);
        meta.truncated |= read.truncated;
        meta.notes.extend(read.notes);
        Ok(Json(Envelope::ok(
            target.to_string(),
            crate::types::RedisValueData {
                key: read.data.key,
                key_type: read.data.key_type,
                value: trimmed_value,
            },
            meta,
        )))
    }
}

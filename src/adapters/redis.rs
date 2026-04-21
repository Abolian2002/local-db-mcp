use redis::{AsyncCommands, Cmd, aio::MultiplexedConnection};
use serde_json::{Map, Value, json};

use crate::{
    error::AppError,
    types::{RedisKeyMeta, RedisKeySummary, RedisValueData},
};

#[derive(Clone)]
pub struct RedisAdapter {
    client: redis::Client,
}

pub struct ReadKeyOutcome {
    pub data: RedisValueData,
    pub truncated: bool,
    pub notes: Vec<String>,
}

impl RedisAdapter {
    pub fn connect(dsn: &str) -> Result<Self, AppError> {
        let client = redis::Client::open(dsn)?;
        Ok(Self { client })
    }

    pub async fn ping(&self) -> Result<(), AppError> {
        let mut conn = self.connection().await?;
        let pong: String = redis::cmd("PING").query_async(&mut conn).await?;
        if pong.eq_ignore_ascii_case("pong") {
            Ok(())
        } else {
            Err(AppError::Redis("unexpected PING response".into()))
        }
    }

    pub async fn list_keys(
        &self,
        pattern: &str,
        limit: usize,
    ) -> Result<Vec<RedisKeySummary>, AppError> {
        let mut conn = self.connection().await?;
        let mut cursor: u64 = 0;
        let mut output = Vec::new();

        while output.len() < limit {
            let (next_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(limit.min(100))
                .query_async(&mut conn)
                .await?;

            for key in keys {
                output.push(self.key_summary(&mut conn, &key).await?);
                if output.len() >= limit {
                    break;
                }
            }

            if next_cursor == 0 {
                break;
            }
            cursor = next_cursor;
        }

        Ok(output)
    }

    pub async fn key_meta(&self, key: &str) -> Result<RedisKeyMeta, AppError> {
        let mut conn = self.connection().await?;
        let exists: bool = conn.exists(key).await?;
        if !exists {
            return Ok(RedisKeyMeta {
                key: key.to_string(),
                exists: false,
                key_type: "none".to_string(),
                ttl_seconds: None,
                size_hint: None,
            });
        }

        let key_type = self.key_type(&mut conn, key).await?;
        let ttl_seconds = self.ttl(&mut conn, key).await?;
        let size_hint = self.size_hint(&mut conn, key, &key_type).await?;

        Ok(RedisKeyMeta {
            key: key.to_string(),
            exists,
            key_type,
            ttl_seconds,
            size_hint,
        })
    }

    pub async fn read_key(
        &self,
        key: &str,
        max_items: usize,
        max_chars: usize,
    ) -> Result<ReadKeyOutcome, AppError> {
        let mut conn = self.connection().await?;
        let key_type = self.key_type(&mut conn, key).await?;
        let mut truncated = false;
        let mut notes = Vec::new();

        let value = match key_type.as_str() {
            "string" => {
                let total_len: i64 = redis::cmd("STRLEN").arg(key).query_async(&mut conn).await?;
                let end = max_chars.saturating_sub(1) as isize;
                let prefix: String = redis::cmd("GETRANGE")
                    .arg(key)
                    .arg(0)
                    .arg(end)
                    .query_async(&mut conn)
                    .await?;
                if total_len > max_chars as i64 {
                    truncated = true;
                    notes.push(format!(
                        "string value truncated to {} characters before serialization",
                        max_chars
                    ));
                }
                Value::String(prefix)
            }
            "hash" => {
                let total_len = self.size_hint(&mut conn, key, "hash").await?.unwrap_or(0);
                let pairs = self.scan_pairs(&mut conn, key, max_items).await?;
                if total_len > max_items {
                    truncated = true;
                    notes.push(format!("hash fields truncated to {} entries", max_items));
                }
                let map = pairs
                    .into_iter()
                    .map(|(field, value)| (field, Value::String(value)))
                    .collect::<Map<_, _>>();
                Value::Object(map)
            }
            "list" => {
                let total_len = self.size_hint(&mut conn, key, "list").await?.unwrap_or(0);
                let item: Vec<String> = Cmd::new()
                    .arg("LRANGE")
                    .arg(key)
                    .arg(0)
                    .arg(max_items.saturating_sub(1))
                    .query_async(&mut conn)
                    .await?;
                if total_len > max_items {
                    truncated = true;
                    notes.push(format!("list truncated to {} items", max_items));
                }
                json!(item)
            }
            "set" => {
                let total_len = self.size_hint(&mut conn, key, "set").await?.unwrap_or(0);
                let item = self.scan_members(&mut conn, key, max_items).await?;
                if total_len > max_items {
                    truncated = true;
                    notes.push(format!("set truncated to {} members", max_items));
                }
                json!(item)
            }
            "zset" => {
                let total_len = self.size_hint(&mut conn, key, "zset").await?.unwrap_or(0);
                let item: Vec<(String, f64)> = Cmd::new()
                    .arg("ZRANGE")
                    .arg(key)
                    .arg(0)
                    .arg(max_items.saturating_sub(1))
                    .arg("WITHSCORES")
                    .query_async(&mut conn)
                    .await?;
                if total_len > max_items {
                    truncated = true;
                    notes.push(format!("sorted set truncated to {} members", max_items));
                }
                json!(
                    item.into_iter()
                        .map(|(member, score)| json!({"member": member, "score": score}))
                        .collect::<Vec<_>>()
                )
            }
            other => Value::String(format!("<unsupported redis type: {}>", other)),
        };

        Ok(ReadKeyOutcome {
            data: RedisValueData {
                key: key.to_string(),
                key_type,
                value,
            },
            truncated,
            notes,
        })
    }

    async fn key_summary(
        &self,
        conn: &mut MultiplexedConnection,
        key: &str,
    ) -> Result<RedisKeySummary, AppError> {
        Ok(RedisKeySummary {
            key: key.to_string(),
            key_type: self.key_type(conn, key).await?,
            ttl_seconds: self.ttl(conn, key).await?,
        })
    }

    async fn key_type(
        &self,
        conn: &mut MultiplexedConnection,
        key: &str,
    ) -> Result<String, AppError> {
        redis::cmd("TYPE")
            .arg(key)
            .query_async(conn)
            .await
            .map_err(Into::into)
    }

    async fn ttl(
        &self,
        conn: &mut MultiplexedConnection,
        key: &str,
    ) -> Result<Option<i64>, AppError> {
        let ttl: i64 = redis::cmd("TTL").arg(key).query_async(conn).await?;
        Ok((ttl >= 0).then_some(ttl))
    }

    async fn size_hint(
        &self,
        conn: &mut MultiplexedConnection,
        key: &str,
        key_type: &str,
    ) -> Result<Option<usize>, AppError> {
        let raw: i64 = match key_type {
            "string" => redis::cmd("STRLEN").arg(key).query_async(conn).await?,
            "hash" => redis::cmd("HLEN").arg(key).query_async(conn).await?,
            "list" => redis::cmd("LLEN").arg(key).query_async(conn).await?,
            "set" => redis::cmd("SCARD").arg(key).query_async(conn).await?,
            "zset" => redis::cmd("ZCARD").arg(key).query_async(conn).await?,
            _ => return Ok(None),
        };
        Ok((raw >= 0).then_some(raw as usize))
    }

    async fn scan_members(
        &self,
        conn: &mut MultiplexedConnection,
        key: &str,
        max_items: usize,
    ) -> Result<Vec<String>, AppError> {
        let mut cursor: u64 = 0;
        let mut output = Vec::new();

        while output.len() < max_items {
            let remaining = max_items.saturating_sub(output.len()).min(100);
            let (next_cursor, members): (u64, Vec<String>) = redis::cmd("SSCAN")
                .arg(key)
                .arg(cursor)
                .arg("COUNT")
                .arg(remaining.max(1))
                .query_async(conn)
                .await?;

            output.extend(members);
            if next_cursor == 0 || output.len() >= max_items {
                break;
            }
            cursor = next_cursor;
        }

        output.truncate(max_items);
        Ok(output)
    }

    async fn scan_pairs(
        &self,
        conn: &mut MultiplexedConnection,
        key: &str,
        max_items: usize,
    ) -> Result<Vec<(String, String)>, AppError> {
        let mut cursor: u64 = 0;
        let mut output = Vec::new();

        while output.len() < max_items {
            let remaining = max_items.saturating_sub(output.len()).min(100);
            let (next_cursor, pairs): (u64, Vec<(String, String)>) = redis::cmd("HSCAN")
                .arg(key)
                .arg(cursor)
                .arg("COUNT")
                .arg(remaining.max(1))
                .query_async(conn)
                .await?;

            output.extend(pairs);
            if next_cursor == 0 || output.len() >= max_items {
                break;
            }
            cursor = next_cursor;
        }

        output.truncate(max_items);
        Ok(output)
    }

    async fn connection(&self) -> Result<MultiplexedConnection, AppError> {
        self.client
            .get_multiplexed_async_connection()
            .await
            .map_err(Into::into)
    }
}

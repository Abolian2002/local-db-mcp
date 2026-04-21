use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone)]
pub struct Limits {
    pub row_limit: usize,
    pub key_limit: usize,
    pub value_chars: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ResponseMeta {
    pub truncated: bool,
    pub row_count: usize,
    pub notes: Vec<String>,
}

impl ResponseMeta {
    pub fn new(row_count: usize) -> Self {
        Self {
            truncated: false,
            row_count,
            notes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct Envelope<T> {
    pub ok: bool,
    pub target: String,
    pub data: T,
    pub meta: ResponseMeta,
}

impl<T> Envelope<T> {
    pub fn ok(target: impl Into<String>, data: T, meta: ResponseMeta) -> Self {
        Self {
            ok: true,
            target: target.into(),
            data,
            meta,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TargetSummary {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub enabled: bool,
    pub readonly: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct HealthCheckData {
    pub server_name: String,
    pub query_timeout_secs: u64,
    pub targets: Vec<TargetHealth>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TargetHealth {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub status: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DatabaseList {
    pub databases: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TableRef {
    pub database: String,
    pub schema: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TableList {
    pub tables: Vec<TableRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub default_value: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct IndexInfo {
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TableDescription {
    pub database: String,
    pub schema: String,
    pub table: String,
    pub columns: Vec<ColumnInfo>,
    pub primary_key: Vec<String>,
    pub indexes: Vec<IndexInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct QueryResultData {
    pub columns: Vec<String>,
    pub rows: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RedisKeySummary {
    pub key: String,
    pub key_type: String,
    pub ttl_seconds: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RedisKeyList {
    pub keys: Vec<RedisKeySummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RedisKeyMeta {
    pub key: String,
    pub exists: bool,
    pub key_type: String,
    pub ttl_seconds: Option<i64>,
    pub size_hint: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RedisValueData {
    pub key: String,
    pub key_type: String,
    pub value: Value,
}

pub fn truncate_json_value(value: Value, max_chars: usize) -> (Value, bool) {
    let mut truncated = false;
    let mut value = value;
    truncate_in_place(&mut value, max_chars, &mut truncated);
    (value, truncated)
}

fn truncate_in_place(value: &mut Value, max_chars: usize, truncated: &mut bool) {
    match value {
        Value::String(text) => {
            if text.chars().count() > max_chars {
                *text = text.chars().take(max_chars).collect::<String>() + "…";
                *truncated = true;
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                truncate_in_place(item, max_chars, truncated);
            }
        }
        Value::Object(map) => {
            for item in map.values_mut() {
                truncate_in_place(item, max_chars, truncated);
            }
        }
        _ => {}
    }
}

pub fn rows_to_query_data(
    columns: Vec<String>,
    rows: Vec<Map<String, Value>>,
    limits: &Limits,
) -> (QueryResultData, ResponseMeta) {
    let total_count = rows.len();
    let mut meta = ResponseMeta::new(total_count);
    let mut row_values = rows
        .into_iter()
        .take(limits.row_limit)
        .map(Value::Object)
        .collect::<Vec<_>>();

    if total_count > limits.row_limit {
        meta.truncated = true;
        meta.notes
            .push(format!("result truncated to {} rows", limits.row_limit));
    }

    for row in &mut row_values {
        let (trimmed, was_truncated) = truncate_json_value(row.clone(), limits.value_chars);
        *row = trimmed;
        if was_truncated {
            meta.truncated = true;
        }
    }

    if meta.truncated {
        meta.notes.push(format!(
            "long values trimmed to {} characters",
            limits.value_chars
        ));
    }

    (
        QueryResultData {
            columns,
            rows: row_values,
        },
        meta,
    )
}

pub fn single_json_data(value: Value, limits: &Limits) -> (Value, ResponseMeta) {
    let (trimmed, truncated) = truncate_json_value(value, limits.value_chars);
    let mut meta = ResponseMeta::new(1);
    meta.truncated = truncated;
    if truncated {
        meta.notes.push(format!(
            "long values trimmed to {} characters",
            limits.value_chars
        ));
    }
    (trimmed, meta)
}

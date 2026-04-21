use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use rmcp::{
    Json, ServerHandler,
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{ServerCapabilities, ServerInfo},
    tool, tool_handler, tool_router,
};
use schemars::JsonSchema;
use serde::Deserialize;
use tokio::time::timeout;

use crate::{
    adapters::{mysql::MySqlAdapter, postgres::PostgresAdapter, redis::RedisAdapter},
    config::{AppConfig, TargetKind},
    error::AppError,
    types::{Envelope, Limits, TargetSummary},
};

#[derive(Clone)]
pub struct LocalDbServer {
    config: Arc<AppConfig>,
    targets: Arc<BTreeMap<String, TargetHandle>>,
    tool_router: ToolRouter<Self>,
}

#[derive(Clone)]
enum TargetHandle {
    Postgres {
        adapter: Option<PostgresAdapter>,
        enabled: bool,
    },
    Mysql {
        adapter: Option<MySqlAdapter>,
        enabled: bool,
    },
    Redis {
        adapter: Option<RedisAdapter>,
        enabled: bool,
    },
}

impl LocalDbServer {
    pub async fn from_config(config: AppConfig) -> Result<Self, AppError> {
        let mut targets = BTreeMap::new();

        for (id, target) in &config.targets {
            let handle = match target.kind {
                TargetKind::Postgres => TargetHandle::Postgres {
                    adapter: if target.enabled {
                        Some(PostgresAdapter::connect(&target.dsn).await?)
                    } else {
                        None
                    },
                    enabled: target.enabled,
                },
                TargetKind::Mysql => TargetHandle::Mysql {
                    adapter: if target.enabled {
                        Some(MySqlAdapter::connect(&target.dsn).await?)
                    } else {
                        None
                    },
                    enabled: target.enabled,
                },
                TargetKind::Redis => TargetHandle::Redis {
                    adapter: if target.enabled {
                        Some(RedisAdapter::connect(&target.dsn)?)
                    } else {
                        None
                    },
                    enabled: target.enabled,
                },
            };
            targets.insert(id.clone(), handle);
        }

        Ok(Self {
            config: Arc::new(config),
            targets: Arc::new(targets),
            tool_router: Self::tool_router(),
        })
    }

    pub fn server_name(&self) -> &str {
        &self.config.server.name
    }

    pub fn runtime_limits(&self) -> Limits {
        Limits {
            row_limit: self.config.server.default_row_limit,
            key_limit: self.config.server.default_key_limit,
            value_chars: self.config.server.max_value_chars,
        }
    }

    pub fn max_row_limit(&self) -> usize {
        self.config.server.max_row_limit
    }

    pub fn max_key_limit(&self) -> usize {
        self.config.server.max_key_limit
    }

    pub fn query_timeout_secs(&self) -> u64 {
        self.config.server.query_timeout_secs
    }

    pub fn target_summaries(&self) -> Vec<TargetSummary> {
        self.targets
            .iter()
            .map(|(id, target)| match target {
                TargetHandle::Postgres { enabled, .. } => TargetSummary {
                    id: id.clone(),
                    kind: "postgres".into(),
                    enabled: *enabled,
                    readonly: true,
                },
                TargetHandle::Mysql { enabled, .. } => TargetSummary {
                    id: id.clone(),
                    kind: "mysql".into(),
                    enabled: *enabled,
                    readonly: true,
                },
                TargetHandle::Redis { enabled, .. } => TargetSummary {
                    id: id.clone(),
                    kind: "redis".into(),
                    enabled: *enabled,
                    readonly: true,
                },
            })
            .collect()
    }

    pub async fn with_timeout<F, T>(&self, label: &str, future: F) -> Result<T, AppError>
    where
        F: Future<Output = Result<T, AppError>>,
    {
        timeout(Duration::from_secs(self.query_timeout_secs()), future)
            .await
            .map_err(|_| AppError::Timeout(label.to_string()))?
    }

    pub async fn probe_target(&self, target: &str) -> Result<(), AppError> {
        match self.enabled_target(target)? {
            TargetHandle::Postgres { adapter, .. } => {
                self.required_pg(target, adapter)?.ping().await
            }
            TargetHandle::Mysql { adapter, .. } => {
                self.required_mysql(target, adapter)?.ping().await
            }
            TargetHandle::Redis { adapter, .. } => {
                self.required_redis(target, adapter)?.ping().await
            }
        }
    }

    pub async fn list_databases_for(&self, target: &str) -> Result<Vec<String>, AppError> {
        match self.enabled_target(target)? {
            TargetHandle::Postgres { adapter, .. } => {
                self.required_pg(target, adapter)?.list_databases().await
            }
            TargetHandle::Mysql { adapter, .. } => {
                self.required_mysql(target, adapter)?.list_databases().await
            }
            TargetHandle::Redis { .. } => Err(AppError::NotSqlTarget(target.to_string())),
        }
    }

    pub async fn list_tables_for(
        &self,
        target: &str,
        database: Option<&str>,
        schema: Option<&str>,
    ) -> Result<Vec<crate::types::TableRef>, AppError> {
        match self.enabled_target(target)? {
            TargetHandle::Postgres { adapter, .. } => {
                self.required_pg(target, adapter)?
                    .list_tables(database, schema)
                    .await
            }
            TargetHandle::Mysql { adapter, .. } => {
                self.required_mysql(target, adapter)?
                    .list_tables(database, schema)
                    .await
            }
            TargetHandle::Redis { .. } => Err(AppError::NotSqlTarget(target.to_string())),
        }
    }

    pub async fn describe_table_for(
        &self,
        target: &str,
        schema: &str,
        table: &str,
    ) -> Result<crate::types::TableDescription, AppError> {
        match self.enabled_target(target)? {
            TargetHandle::Postgres { adapter, .. } => {
                self.required_pg(target, adapter)?
                    .describe_table(schema, table)
                    .await
            }
            TargetHandle::Mysql { adapter, .. } => {
                self.required_mysql(target, adapter)?
                    .describe_table(schema, table)
                    .await
            }
            TargetHandle::Redis { .. } => Err(AppError::NotSqlTarget(target.to_string())),
        }
    }

    pub async fn query_rows_for(
        &self,
        target: &str,
        query: &str,
        max_rows: usize,
    ) -> Result<(Vec<String>, Vec<serde_json::Map<String, serde_json::Value>>), AppError> {
        match self.enabled_target(target)? {
            TargetHandle::Postgres { adapter, .. } => {
                self.required_pg(target, adapter)?
                    .query_rows(query, max_rows)
                    .await
            }
            TargetHandle::Mysql { adapter, .. } => {
                self.required_mysql(target, adapter)?
                    .query_rows(query, max_rows)
                    .await
            }
            TargetHandle::Redis { .. } => Err(AppError::NotSqlTarget(target.to_string())),
        }
    }

    pub fn sample_query_for(
        &self,
        target: &str,
        schema: &str,
        table: &str,
        limit: usize,
    ) -> Result<String, AppError> {
        match self.enabled_target(target)? {
            TargetHandle::Postgres { adapter, .. } => Ok(self
                .required_pg(target, adapter)?
                .sample_query(schema, table, limit)),
            TargetHandle::Mysql { adapter, .. } => Ok(self
                .required_mysql(target, adapter)?
                .sample_query(schema, table, limit)),
            TargetHandle::Redis { .. } => Err(AppError::NotSqlTarget(target.to_string())),
        }
    }

    pub fn redis_target(&self, target: &str) -> Result<&RedisAdapter, AppError> {
        match self.enabled_target(target)? {
            TargetHandle::Postgres { .. } | TargetHandle::Mysql { .. } => {
                Err(AppError::NotRedisTarget(target.to_string()))
            }
            TargetHandle::Redis { adapter, .. } => self.required_redis(target, adapter),
        }
    }

    fn enabled_target(&self, target: &str) -> Result<&TargetHandle, AppError> {
        let handle = self
            .targets
            .get(target)
            .ok_or_else(|| AppError::UnknownTarget(target.to_string()))?;

        let enabled = match handle {
            TargetHandle::Postgres { enabled, .. }
            | TargetHandle::Mysql { enabled, .. }
            | TargetHandle::Redis { enabled, .. } => *enabled,
        };

        if !enabled {
            return Err(AppError::DisabledTarget(target.to_string()));
        }

        Ok(handle)
    }

    fn required_pg<'a>(
        &self,
        target: &str,
        adapter: &'a Option<PostgresAdapter>,
    ) -> Result<&'a PostgresAdapter, AppError> {
        adapter.as_ref().ok_or_else(|| {
            AppError::InvalidConfig(format!("target `{}` has no postgres adapter", target))
        })
    }

    fn required_mysql<'a>(
        &self,
        target: &str,
        adapter: &'a Option<MySqlAdapter>,
    ) -> Result<&'a MySqlAdapter, AppError> {
        adapter.as_ref().ok_or_else(|| {
            AppError::InvalidConfig(format!("target `{}` has no mysql adapter", target))
        })
    }

    fn required_redis<'a>(
        &self,
        target: &str,
        adapter: &'a Option<RedisAdapter>,
    ) -> Result<&'a RedisAdapter, AppError> {
        adapter.as_ref().ok_or_else(|| {
            AppError::InvalidConfig(format!("target `{}` has no redis adapter", target))
        })
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct TargetOnly {
    pub target: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListTablesRequest {
    pub target: String,
    pub database: Option<String>,
    pub schema: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DescribeTableRequest {
    pub target: String,
    pub schema: String,
    pub table: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SampleRowsRequest {
    pub target: String,
    pub schema: String,
    pub table: String,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ReadQueryRequest {
    pub target: String,
    pub query: String,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RedisKeysRequest {
    pub target: String,
    pub pattern: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RedisKeyRequest {
    pub target: String,
    pub key: String,
}

#[tool_router]
impl LocalDbServer {
    #[tool(
        description = "Check server health and per-target connectivity",
        annotations(read_only_hint = true)
    )]
    pub async fn health_check(
        &self,
    ) -> Result<Json<Envelope<crate::types::HealthCheckData>>, rmcp::ErrorData> {
        self.health_payload().await.map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "List all configured local database targets",
        annotations(read_only_hint = true)
    )]
    pub async fn list_targets(&self) -> Json<Envelope<Vec<TargetSummary>>> {
        self.targets_payload()
    }

    #[tool(
        description = "List logical databases or schemas for a SQL target",
        annotations(read_only_hint = true)
    )]
    pub async fn list_databases(
        &self,
        Parameters(request): Parameters<TargetOnly>,
    ) -> Result<Json<Envelope<crate::types::DatabaseList>>, rmcp::ErrorData> {
        self.list_databases_payload(&request.target)
            .await
            .map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "List base tables for a SQL target",
        annotations(read_only_hint = true)
    )]
    pub async fn list_tables(
        &self,
        Parameters(request): Parameters<ListTablesRequest>,
    ) -> Result<Json<Envelope<crate::types::TableList>>, rmcp::ErrorData> {
        self.list_tables_payload(
            &request.target,
            request.database.as_deref(),
            request.schema.as_deref(),
        )
        .await
        .map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "Describe the columns and indexes of a SQL table",
        annotations(read_only_hint = true)
    )]
    pub async fn describe_table(
        &self,
        Parameters(request): Parameters<DescribeTableRequest>,
    ) -> Result<Json<Envelope<crate::types::TableDescription>>, rmcp::ErrorData> {
        self.describe_table_payload(&request.target, &request.schema, &request.table)
            .await
            .map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "Fetch a small sample of rows from a SQL table",
        annotations(read_only_hint = true)
    )]
    pub async fn sample_rows(
        &self,
        Parameters(request): Parameters<SampleRowsRequest>,
    ) -> Result<Json<Envelope<crate::types::QueryResultData>>, rmcp::ErrorData> {
        self.sample_rows_payload(
            &request.target,
            &request.schema,
            &request.table,
            request.limit,
        )
        .await
        .map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "Run a strictly read-only SQL query",
        annotations(read_only_hint = true)
    )]
    pub async fn run_read_query(
        &self,
        Parameters(request): Parameters<ReadQueryRequest>,
    ) -> Result<Json<Envelope<crate::types::QueryResultData>>, rmcp::ErrorData> {
        self.run_read_query_payload(&request.target, &request.query, request.limit)
            .await
            .map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "List Redis keys via SCAN with a safe limit",
        annotations(read_only_hint = true)
    )]
    pub async fn list_redis_keys(
        &self,
        Parameters(request): Parameters<RedisKeysRequest>,
    ) -> Result<Json<Envelope<crate::types::RedisKeyList>>, rmcp::ErrorData> {
        let pattern = request.pattern.as_deref().unwrap_or("*");
        self.list_redis_keys_payload(&request.target, pattern, request.limit)
            .await
            .map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "Read a single Redis key and trim long values",
        annotations(read_only_hint = true)
    )]
    pub async fn read_redis_key(
        &self,
        Parameters(request): Parameters<RedisKeyRequest>,
    ) -> Result<Json<Envelope<crate::types::RedisValueData>>, rmcp::ErrorData> {
        self.read_redis_key_payload(&request.target, &request.key)
            .await
            .map_err(|e| e.to_mcp())
    }

    #[tool(
        description = "Read metadata for a single Redis key",
        annotations(read_only_hint = true)
    )]
    pub async fn redis_key_meta(
        &self,
        Parameters(request): Parameters<RedisKeyRequest>,
    ) -> Result<Json<Envelope<crate::types::RedisKeyMeta>>, rmcp::ErrorData> {
        self.redis_key_meta_payload(&request.target, &request.key)
            .await
            .map_err(|e| e.to_mcp())
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for LocalDbServer {
    fn get_info(&self) -> ServerInfo {
        let info = ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(
                rmcp::model::Implementation::new(
                    self.config.server.name.clone(),
                    env!("CARGO_PKG_VERSION"),
                )
                .with_title("Local DB MCP")
                .with_description(
                    "Unified read-only MCP server for local PostgreSQL, MySQL, and Redis targets.",
                ),
            );

        match &self.config.server.instructions {
            Some(instructions) => info.with_instructions(instructions.clone()),
            None => info,
        }
    }
}

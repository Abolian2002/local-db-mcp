use rmcp::ErrorData as McpError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("failed to read config {path}: {source}")]
    ReadConfig {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse config {path}: {source}")]
    ParseConfig {
        path: String,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("unknown target: {0}")]
    UnknownTarget(String),
    #[error("target `{0}` is disabled")]
    DisabledTarget(String),
    #[error("target `{0}` is not an SQL database")]
    NotSqlTarget(String),
    #[error("target `{0}` is not a Redis database")]
    NotRedisTarget(String),
    #[error("query rejected: {0}")]
    QueryRejected(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("operation timed out: {0}")]
    Timeout(String),
    #[error("database error: {0}")]
    Database(String),
    #[error("redis error: {0}")]
    Redis(String),
}

impl AppError {
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::InvalidRequest(message.into())
    }

    pub fn to_mcp(&self) -> McpError {
        match self {
            Self::UnknownTarget(_)
            | Self::DisabledTarget(_)
            | Self::NotSqlTarget(_)
            | Self::NotRedisTarget(_)
            | Self::QueryRejected(_)
            | Self::InvalidRequest(_) => McpError::invalid_params(self.to_string(), None),
            Self::InvalidConfig(_) => McpError::internal_error(self.to_string(), None),
            Self::ReadConfig { .. }
            | Self::ParseConfig { .. }
            | Self::Timeout(_)
            | Self::Database(_)
            | Self::Redis(_) => McpError::internal_error(self.to_string(), None),
        }
    }
}

impl From<sqlx::Error> for AppError {
    fn from(value: sqlx::Error) -> Self {
        Self::Database(value.to_string())
    }
}

impl From<redis::RedisError> for AppError {
    fn from(value: redis::RedisError) -> Self {
        Self::Redis(value.to_string())
    }
}

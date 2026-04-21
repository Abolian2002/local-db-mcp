use std::{collections::BTreeMap, fs, path::Path};

use serde::Deserialize;

use crate::error::AppError;

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub targets: BTreeMap<String, TargetConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    pub name: String,
    pub instructions: Option<String>,
    pub default_row_limit: usize,
    pub max_row_limit: usize,
    pub default_key_limit: usize,
    pub max_key_limit: usize,
    pub max_value_chars: usize,
    pub query_timeout_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TargetConfig {
    #[serde(rename = "type")]
    pub kind: TargetKind,
    pub dsn: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TargetKind {
    Postgres,
    Mysql,
    Redis,
}

impl AppConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, AppError> {
        let path = path.as_ref();
        let raw = fs::read_to_string(path).map_err(|source| AppError::ReadConfig {
            path: path.display().to_string(),
            source,
        })?;
        let config: Self = toml::from_str(&raw).map_err(|source| AppError::ParseConfig {
            path: path.display().to_string(),
            source,
        })?;

        if config.server.default_row_limit == 0 || config.server.max_row_limit == 0 {
            return Err(AppError::InvalidConfig(
                "row limits must be greater than 0".into(),
            ));
        }
        if config.server.default_key_limit == 0 || config.server.max_key_limit == 0 {
            return Err(AppError::InvalidConfig(
                "key limits must be greater than 0".into(),
            ));
        }
        if config.server.default_row_limit > config.server.max_row_limit {
            return Err(AppError::InvalidConfig(
                "default_row_limit cannot exceed max_row_limit".into(),
            ));
        }
        if config.server.default_key_limit > config.server.max_key_limit {
            return Err(AppError::InvalidConfig(
                "default_key_limit cannot exceed max_key_limit".into(),
            ));
        }
        if config.server.max_value_chars == 0 {
            return Err(AppError::InvalidConfig(
                "max_value_chars must be greater than 0".into(),
            ));
        }
        if config.targets.is_empty() {
            return Err(AppError::InvalidConfig(
                "at least one target must be configured".into(),
            ));
        }

        Ok(config)
    }
}

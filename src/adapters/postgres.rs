use futures_util::TryStreamExt;
use serde_json::{Map, Value};
use sqlx::{
    Column, Executor, Row,
    postgres::{PgPool, PgPoolOptions},
    query_scalar,
};

use crate::{
    error::AppError,
    types::{ColumnInfo, IndexInfo, TableDescription, TableRef},
};

#[derive(Clone)]
pub struct PostgresAdapter {
    pool: PgPool,
}

impl PostgresAdapter {
    pub async fn connect(dsn: &str) -> Result<Self, AppError> {
        let pool = PgPoolOptions::new().max_connections(5).connect(dsn).await?;
        Ok(Self { pool })
    }

    pub async fn ping(&self) -> Result<(), AppError> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    pub async fn list_databases(&self) -> Result<Vec<String>, AppError> {
        let rows = sqlx::query(
            r#"
            SELECT datname
            FROM pg_database
            WHERE datistemplate = false
            ORDER BY datname
        "#,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.try_get::<String, _>("datname").ok())
            .collect())
    }

    pub async fn list_tables(
        &self,
        database: Option<&str>,
        schema: Option<&str>,
    ) -> Result<Vec<TableRef>, AppError> {
        let rows = sqlx::query(
            r#"
            SELECT current_database() AS database_name, table_schema, table_name
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE'
              AND ($1::text IS NULL OR current_database() = $1)
              AND ($2::text IS NULL OR table_schema = $2)
            ORDER BY table_schema, table_name
        "#,
        )
        .bind(database)
        .bind(schema)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| TableRef {
                database: row
                    .try_get::<String, _>("database_name")
                    .unwrap_or_default(),
                schema: row
                    .try_get::<String, _>("table_schema")
                    .unwrap_or_else(|_| "public".to_string()),
                name: row.try_get::<String, _>("table_name").unwrap_or_default(),
            })
            .collect())
    }

    pub async fn describe_table(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<TableDescription, AppError> {
        let rows = sqlx::query(
            r#"
            SELECT current_database() AS database_name, column_name, data_type, udt_name, is_nullable, column_default
            FROM information_schema.columns
            WHERE table_schema = $1 AND table_name = $2
            ORDER BY ordinal_position
        "#,
        )
        .bind(schema)
        .bind(table)
        .fetch_all(&self.pool)
        .await?;

        if rows.is_empty() {
            return Err(AppError::invalid_request(format!(
                "table {}.{} not found",
                schema, table
            )));
        }

        let database = rows[0]
            .try_get::<String, _>("database_name")
            .unwrap_or_default();
        let columns = rows
            .iter()
            .map(|row| ColumnInfo {
                name: row.try_get::<String, _>("column_name").unwrap_or_default(),
                data_type: match (
                    row.try_get::<String, _>("data_type"),
                    row.try_get::<String, _>("udt_name"),
                ) {
                    (Ok(data_type), Ok(udt_name)) if data_type.eq_ignore_ascii_case("USER-DEFINED") => {
                        udt_name
                    }
                    (Ok(data_type), _) => data_type,
                    _ => String::new(),
                },
                nullable: row
                    .try_get::<String, _>("is_nullable")
                    .map(|v| v.eq_ignore_ascii_case("yes"))
                    .unwrap_or(false),
                default_value: row
                    .try_get::<Option<String>, _>("column_default")
                    .ok()
                    .flatten(),
            })
            .collect::<Vec<_>>();

        Ok(TableDescription {
            database,
            schema: schema.to_string(),
            table: table.to_string(),
            primary_key: self.primary_key_columns(schema, table).await?,
            indexes: self.indexes(schema, table).await?,
            columns,
        })
    }

    pub async fn query_rows(
        &self,
        query: &str,
        max_rows: usize,
    ) -> Result<(Vec<String>, Vec<Map<String, Value>>), AppError> {
        let mut conn = self.pool.acquire().await?;
        let describe = conn.describe(query).await?;
        let columns = describe
            .columns()
            .iter()
            .map(|column| column.name().to_string())
            .collect::<Vec<_>>();
        drop(conn);

        let wrapped_query = format!(
            "SELECT row_to_json(__q)::json AS row_json FROM ({}) AS __q LIMIT {}",
            query,
            max_rows.saturating_add(1)
        );
        let mut stream = query_scalar::<_, Value>(&wrapped_query).fetch(&self.pool);
        let mut rows = Vec::with_capacity(max_rows.saturating_add(1));

        while let Some(row_json) = stream.try_next().await? {
            rows.push(match row_json {
                Value::Object(map) => map,
                other => {
                    let mut map = Map::new();
                    if let Some(first_column) = columns.first() {
                        map.insert(first_column.clone(), other);
                    }
                    map
                }
            });
            if rows.len() > max_rows {
                break;
            }
        }

        Ok((columns, rows))
    }

    pub fn sample_query(&self, schema: &str, table: &str, limit: usize) -> String {
        format!(
            "SELECT * FROM \"{}\".\"{}\" LIMIT {}",
            schema.replace('"', ""),
            table.replace('"', ""),
            limit
        )
    }

    async fn primary_key_columns(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Vec<String>, AppError> {
        let rows = sqlx::query(
            r#"
            SELECT kcu.column_name
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema = kcu.table_schema
             AND tc.table_name = kcu.table_name
            WHERE tc.constraint_type = 'PRIMARY KEY'
              AND tc.table_schema = $1
              AND tc.table_name = $2
            ORDER BY kcu.ordinal_position
        "#,
        )
        .bind(schema)
        .bind(table)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.try_get::<String, _>("column_name").ok())
            .collect())
    }

    async fn indexes(&self, schema: &str, table: &str) -> Result<Vec<IndexInfo>, AppError> {
        let rows = sqlx::query(
            r#"
            SELECT
                tc.constraint_name AS index_name,
                kcu.column_name AS column_name,
                CASE WHEN tc.constraint_type = 'UNIQUE' THEN 1 ELSE 0 END AS is_unique
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema = kcu.table_schema
             AND tc.table_name = kcu.table_name
            WHERE tc.table_schema = $1
              AND tc.table_name = $2
              AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
            ORDER BY tc.constraint_name, kcu.ordinal_position
        "#,
        )
        .bind(schema)
        .bind(table)
        .fetch_all(&self.pool)
        .await?;

        let mut grouped = std::collections::BTreeMap::<String, IndexInfo>::new();
        for row in rows {
            let name = row.try_get::<String, _>("index_name").unwrap_or_default();
            let entry = grouped.entry(name.clone()).or_insert(IndexInfo {
                name,
                columns: Vec::new(),
                unique: row.try_get::<i64, _>("is_unique").unwrap_or(0) != 0,
            });
            if let Ok(column) = row.try_get::<String, _>("column_name") {
                entry.columns.push(column);
            }
        }

        Ok(grouped.into_values().collect())
    }
}

use futures_util::TryStreamExt;
use serde_json::{Map, Number, Value};
use sqlx::{
    Column, Row, TypeInfo,
    mysql::{MySqlPool, MySqlPoolOptions, MySqlRow},
};

use crate::{
    error::AppError,
    types::{ColumnInfo, IndexInfo, TableDescription, TableRef},
};

#[derive(Clone)]
pub struct MySqlAdapter {
    pool: MySqlPool,
}

impl MySqlAdapter {
    pub async fn connect(dsn: &str) -> Result<Self, AppError> {
        let pool = MySqlPoolOptions::new()
            .max_connections(5)
            .connect(dsn)
            .await?;
        Ok(Self { pool })
    }

    pub async fn ping(&self) -> Result<(), AppError> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    pub async fn list_databases(&self) -> Result<Vec<String>, AppError> {
        let rows: Vec<(Vec<u8>,)> = sqlx::query_as(
            r#"
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
            ORDER BY schema_name
        "#,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(schema_name,)| String::from_utf8_lossy(&schema_name).into_owned())
            .collect())
    }

    pub async fn list_tables(
        &self,
        database: Option<&str>,
        schema: Option<&str>,
    ) -> Result<Vec<TableRef>, AppError> {
        let selected_schema = schema.or(database);
        let rows: Vec<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            r#"
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE'
              AND (? IS NULL OR table_schema = ?)
            ORDER BY table_schema, table_name
        "#,
        )
        .bind(selected_schema)
        .bind(selected_schema)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|(schema_name, table_name)| {
                let schema_name = String::from_utf8_lossy(&schema_name).into_owned();
                let table_name = String::from_utf8_lossy(&table_name).into_owned();
                TableRef {
                database: schema_name.clone(),
                schema: schema_name,
                name: table_name,
            }})
            .collect())
    }

    pub async fn describe_table(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<TableDescription, AppError> {
        let rows: Vec<(Vec<u8>, Vec<u8>, Vec<u8>, Option<Vec<u8>>)> = sqlx::query_as(
            r#"
            SELECT column_name, data_type, is_nullable, column_default
            FROM information_schema.columns
            WHERE table_schema = ? AND table_name = ?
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

        let columns = rows
            .iter()
            .map(|(column_name, data_type, is_nullable, column_default)| ColumnInfo {
                name: String::from_utf8_lossy(column_name).into_owned(),
                data_type: String::from_utf8_lossy(data_type).into_owned(),
                nullable: String::from_utf8_lossy(is_nullable).eq_ignore_ascii_case("yes"),
                default_value: column_default
                    .as_ref()
                    .map(|value| String::from_utf8_lossy(value).into_owned()),
            })
            .collect::<Vec<_>>();

        Ok(TableDescription {
            database: schema.to_string(),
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
        let mut stream = sqlx::query(query).fetch(&self.pool);
        let mut columns = Vec::new();
        let mut rows = Vec::with_capacity(max_rows.saturating_add(1));

        while let Some(row) = stream.try_next().await? {
            if columns.is_empty() {
                columns = row.columns().iter().map(|c| c.name().to_string()).collect();
            }
            rows.push(mysql_row_to_json(&row));
            if rows.len() > max_rows {
                break;
            }
        }

        Ok((columns, rows))
    }

    pub fn sample_query(&self, schema: &str, table: &str, limit: usize) -> String {
        format!(
            "SELECT * FROM `{}`.`{}` LIMIT {}",
            schema.replace('`', ""),
            table.replace('`', ""),
            limit
        )
    }

    async fn primary_key_columns(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Vec<String>, AppError> {
        let rows: Vec<(Vec<u8>,)> = sqlx::query_as(
            r#"
            SELECT kcu.column_name
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema = kcu.table_schema
             AND tc.table_name = kcu.table_name
            WHERE tc.constraint_type = 'PRIMARY KEY'
              AND tc.table_schema = ?
              AND tc.table_name = ?
            ORDER BY kcu.ordinal_position
        "#,
        )
        .bind(schema)
        .bind(table)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(column_name,)| String::from_utf8_lossy(&column_name).into_owned())
            .collect())
    }

    async fn indexes(&self, schema: &str, table: &str) -> Result<Vec<IndexInfo>, AppError> {
        let rows: Vec<(Vec<u8>, Vec<u8>, i64)> = sqlx::query_as(
            r#"
            SELECT
                tc.constraint_name AS index_name,
                kcu.column_name AS column_name,
                CASE WHEN tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE') THEN 1 ELSE 0 END AS is_unique
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema = kcu.table_schema
             AND tc.table_name = kcu.table_name
            WHERE tc.table_schema = ?
              AND tc.table_name = ?
              AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
            ORDER BY tc.constraint_name, kcu.ordinal_position
        "#,
        )
        .bind(schema)
        .bind(table)
        .fetch_all(&self.pool)
        .await?;

        let mut grouped = std::collections::BTreeMap::<String, IndexInfo>::new();
        for (name, column_name, is_unique) in rows {
            let name = String::from_utf8_lossy(&name).into_owned();
            let column_name = String::from_utf8_lossy(&column_name).into_owned();
            let entry = grouped.entry(name.clone()).or_insert(IndexInfo {
                name,
                columns: Vec::new(),
                unique: is_unique != 0,
            });
            entry.columns.push(column_name);
        }

        Ok(grouped.into_values().collect())
    }
}

fn mysql_row_to_json(row: &MySqlRow) -> Map<String, Value> {
    let mut map = Map::new();
    for (index, column) in row.columns().iter().enumerate() {
        map.insert(
            column.name().to_string(),
            mysql_value(row, index, column.type_info().name()),
        );
    }
    map
}

fn mysql_value(row: &MySqlRow, index: usize, type_name: &str) -> Value {
    if let Ok(value) = row.try_get::<Option<String>, _>(index) {
        return value.map(Value::String).unwrap_or(Value::Null);
    }
    if let Ok(value) = row.try_get::<Option<i64>, _>(index) {
        return value
            .map(Number::from)
            .map(Value::Number)
            .unwrap_or(Value::Null);
    }
    if let Ok(value) = row.try_get::<Option<f64>, _>(index) {
        return value
            .and_then(Number::from_f64)
            .map(Value::Number)
            .unwrap_or(Value::Null);
    }
    if let Ok(value) = row.try_get::<Option<bool>, _>(index) {
        return value.map(Value::Bool).unwrap_or(Value::Null);
    }
    if let Ok(value) = row.try_get::<Option<Vec<u8>>, _>(index) {
        return value
            .map(|bytes| Value::String(format!("<{} bytes>", bytes.len())))
            .unwrap_or(Value::Null);
    }

    Value::String(format!("<unhandled:{}>", type_name))
}

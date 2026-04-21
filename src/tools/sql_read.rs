use rmcp::Json;

use crate::{
    error::AppError,
    guards::{limits::effective_limit, sql_guard::ensure_read_only},
    server::LocalDbServer,
    types::{DatabaseList, Envelope, Limits, TableList, rows_to_query_data},
};

impl LocalDbServer {
    pub async fn list_databases_payload(
        &self,
        target: &str,
    ) -> Result<Json<Envelope<DatabaseList>>, AppError> {
        let data = DatabaseList {
            databases: self
                .with_timeout("list_databases", self.list_databases_for(target))
                .await?,
        };
        let meta = crate::types::ResponseMeta::new(data.databases.len());
        Ok(Json(Envelope::ok(target.to_string(), data, meta)))
    }

    pub async fn list_tables_payload(
        &self,
        target: &str,
        database: Option<&str>,
        schema: Option<&str>,
    ) -> Result<Json<Envelope<TableList>>, AppError> {
        let data = TableList {
            tables: self
                .with_timeout(
                    "list_tables",
                    self.list_tables_for(target, database, schema),
                )
                .await?,
        };
        let meta = crate::types::ResponseMeta::new(data.tables.len());
        Ok(Json(Envelope::ok(target.to_string(), data, meta)))
    }

    pub async fn describe_table_payload(
        &self,
        target: &str,
        schema: &str,
        table: &str,
    ) -> Result<Json<Envelope<crate::types::TableDescription>>, AppError> {
        let data = self
            .with_timeout(
                "describe_table",
                self.describe_table_for(target, schema, table),
            )
            .await?;
        let meta = crate::types::ResponseMeta::new(data.columns.len());
        Ok(Json(Envelope::ok(target.to_string(), data, meta)))
    }

    pub async fn sample_rows_payload(
        &self,
        target: &str,
        schema: &str,
        table: &str,
        limit: Option<usize>,
    ) -> Result<Json<Envelope<crate::types::QueryResultData>>, AppError> {
        let safe_limit =
            effective_limit(limit, self.runtime_limits().row_limit, self.max_row_limit())?;
        let query = self.sample_query_for(target, schema, table, safe_limit)?;
        self.run_read_query_payload(target, &query, Some(safe_limit))
            .await
    }

    pub async fn run_read_query_payload(
        &self,
        target: &str,
        query: &str,
        limit: Option<usize>,
    ) -> Result<Json<Envelope<crate::types::QueryResultData>>, AppError> {
        ensure_read_only(query)?;
        let safe_limit =
            effective_limit(limit, self.runtime_limits().row_limit, self.max_row_limit())?;
        let limits = Limits {
            row_limit: safe_limit,
            key_limit: self.runtime_limits().key_limit,
            value_chars: self.runtime_limits().value_chars,
        };
        let (columns, rows) = self
            .with_timeout(
                "run_read_query",
                self.query_rows_for(target, query, safe_limit),
            )
            .await?;
        let (data, meta) = rows_to_query_data(columns, rows, &limits);
        Ok(Json(Envelope::ok(target.to_string(), data, meta)))
    }
}

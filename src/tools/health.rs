use rmcp::Json;

use crate::{
    error::AppError,
    server::LocalDbServer,
    types::{Envelope, HealthCheckData, ResponseMeta, TargetHealth},
};

impl LocalDbServer {
    pub async fn health_payload(&self) -> Result<Json<Envelope<HealthCheckData>>, AppError> {
        let mut targets = Vec::new();
        for target in self.target_summaries() {
            let (status, detail) = if !target.enabled {
                ("disabled".to_string(), "target is disabled".to_string())
            } else {
                match self
                    .with_timeout("probe_target", self.probe_target(&target.id))
                    .await
                {
                    Ok(()) => ("ok".to_string(), "connected".to_string()),
                    Err(err) => ("error".to_string(), err.to_string()),
                }
            };
            targets.push(TargetHealth {
                id: target.id,
                kind: target.kind,
                status,
                detail,
            });
        }

        Ok(Json(Envelope::ok(
            "local_db",
            HealthCheckData {
                server_name: self.server_name().to_string(),
                query_timeout_secs: self.query_timeout_secs(),
                targets,
            },
            ResponseMeta::new(1),
        )))
    }
}

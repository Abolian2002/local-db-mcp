use rmcp::Json;

use crate::{
    server::LocalDbServer,
    types::{Envelope, ResponseMeta, TargetSummary},
};

impl LocalDbServer {
    pub fn targets_payload(&self) -> Json<Envelope<Vec<TargetSummary>>> {
        let targets = self.target_summaries();
        Json(Envelope::ok(
            "local_db",
            targets.clone(),
            ResponseMeta::new(targets.len()),
        ))
    }
}

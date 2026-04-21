mod adapters;
mod config;
mod error;
mod guards;
mod server;
mod tools;
mod types;

use clap::Parser;
use config::AppConfig;
use rmcp::{ServiceExt, transport::stdio};
use tracing_subscriber::{EnvFilter, fmt};

#[derive(Debug, Parser)]
#[command(name = "local-db-mcp")]
#[command(about = "Unified read-only MCP server for local PostgreSQL, MySQL, and Redis.")]
struct Cli {
    #[arg(long, default_value = "config/local-db.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();

    let cli = Cli::parse();
    let config = AppConfig::load(&cli.config)?;
    let service = server::LocalDbServer::from_config(config).await?;

    let transport = stdio();
    let running = service.serve(transport).await?;
    running.waiting().await?;

    Ok(())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("local_db_mcp=info,rmcp=warn"));
    fmt().with_env_filter(filter).without_time().init();
}

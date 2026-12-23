//! A minimal standalone sync server.
//!
//! ```sh
//! cargo run -p conflux-server --example serve
//! # then point clients at http://127.0.0.1:8787 with bearer token "dev"
//! ```

use conflux_server::http::{router, StaticTokens};
use conflux_server::{MemoryServerStore, SyncCore};
use std::collections::HashMap;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let tokens = StaticTokens(HashMap::from([("dev".to_string(), "demo".to_string())]));
    let app = router(core, Arc::new(tokens));

    let addr = "127.0.0.1:8787";
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("conflux reference server listening on http://{addr}");
    println!("  POST /v1/push      GET /v1/changes    GET /v1/snapshot    GET /v1/events");
    println!("  auth: Authorization: Bearer dev   (workspace \"demo\")");
    axum::serve(listener, app).await?;
    Ok(())
}

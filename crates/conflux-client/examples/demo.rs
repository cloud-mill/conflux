//! Two replicas, one embedded server, zero network: watch convergence,
//! offline healing, and a backup restore with automatic replay.
//!
//! ```sh
//! cargo run -p conflux-client --example demo
//! ```

use conflux_client::{EngineConfig, MemoryStore, SyncEngine, SyncStatus};
use conflux_server::{LoopbackTransport, MemoryServerStore, ServerStore, SyncCore};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let config = EngineConfig {
        flush_debounce: Duration::from_millis(10),
        retry_initial: Duration::from_millis(100),
        ..EngineConfig::default()
    };

    let alice_transport = Arc::new(LoopbackTransport::new(core.clone(), "demo"));
    let alice = SyncEngine::builder()
        .store(MemoryStore::new())
        .transport_arc(alice_transport.clone())
        .config(config.clone())
        .spawn()
        .await?;
    let bob = SyncEngine::builder()
        .store(MemoryStore::new())
        .transport_arc(Arc::new(LoopbackTransport::new(core.clone(), "demo")))
        .config(config)
        .spawn()
        .await?;

    println!("1. Alice writes a task; Bob receives it live.");
    alice
        .put(
            "tasks",
            "t1",
            json!({ "title": "Design the API", "done": false }),
        )
        .await?;
    wait(&bob, |b| async move {
        b.get("tasks", "t1").await.unwrap().is_some()
    })
    .await;
    println!(
        "   bob sees: {}",
        bob.get("tasks", "t1").await?.unwrap().data
    );

    println!("2. Alice goes offline and keeps editing.");
    alice_transport.set_online(false);
    alice
        .put(
            "tasks",
            "t1",
            json!({ "title": "Design the API", "done": true }),
        )
        .await?;
    alice
        .put("tasks", "t2", json!({ "title": "Written in a tunnel" }))
        .await?;
    wait(&alice, |a| async move {
        matches!(a.status(), SyncStatus::Offline { .. })
    })
    .await;
    println!("   alice status: {:?}", alice.status());

    println!("3. The workspace is restored from a backup while she is away.");
    let (backup, _) = core.store().snapshot("demo").await?;
    let generation = core.restore("demo", backup).await?;
    println!("   server is now at generation {generation}");

    println!("4. Alice reconnects: her pre-restore edits replay automatically.");
    alice_transport.set_online(true);
    wait(&alice, |a| async move { a.status() == SyncStatus::Synced }).await;
    wait(&bob, |b| async move {
        b.get("tasks", "t2").await.unwrap().is_some()
    })
    .await;
    println!(
        "   bob sees the tunnel edit: {}",
        bob.get("tasks", "t2").await?.unwrap().data
    );
    println!(
        "   alice's recovery log: {} entr(y/ies)",
        alice.recovery().await?.len()
    );

    alice.shutdown().await;
    bob.shutdown().await;
    println!("done: no user was interrupted in the making of this sync.");
    Ok(())
}

async fn wait<F, Fut>(sync: &conflux_client::SyncHandle, f: F)
where
    F: Fn(conflux_client::SyncHandle) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..500 {
        if f(sync.clone()).await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("demo timed out");
}

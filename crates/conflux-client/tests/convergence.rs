//! Convergence under random interleavings.
//!
//! PROTOCOL.md's last invariant: replicas that stop editing and can reach
//! the server end up with identical record sets, whatever the interleaving
//! of outages, restores, slow links and concurrent edits. The scenario
//! tests elsewhere check hand-picked interleavings; this one generates
//! them.
//!
//! Each run is driven by a seeded generator on a paused clock, so a
//! failure is reproducible from the seed printed in the panic message.

#[macro_use]
mod common;

use common::*;
use conflux_client::{EngineConfig, Patch, SyncStatus};
use conflux_core::resolver::FieldLwwResolve;
use conflux_core::types::Record;
use conflux_server::{
    BasicValidator, FieldLww, Lww, MemoryServerStore, MergePolicy, ServerStore, SyncCore,
};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// xorshift64*: tiny, deterministic, and good enough to shuffle a test.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // Any non-zero state works; spread small seeds out.
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n
    }
}

const STEPS: usize = 300;
const SEEDS: std::ops::Range<u64> = 0..12;

/// Three replicas with skewed clocks do random things to a handful of
/// records for a while; then everyone reconnects and must agree.
async fn random_run(policy_name: &str, policy: impl MergePolicy, field_merge: bool, seed: u64) {
    let core: Arc<Core> = Arc::new(SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::default(),
        policy,
    ));
    let mut config: EngineConfig = test_config();
    if field_merge {
        config.field_merged.insert("items".to_string());
    }
    if seed % 2 == 1 {
        // Room for two or three of these ops in a request: every other
        // run delivers its backlogs in several pushes, with whatever the
        // run does next landing between them.
        config.push_bytes = 500;
    }

    let mut replicas = Vec::new();
    for wall_ms in [1_000_000, 1_000_050, 2_000_000] {
        let rig = Rig::new(&core).clock(wall_ms).config(config.clone());
        replicas.push(if field_merge {
            rig.spawn_with(|b| b.resolver(FieldLwwResolve)).await
        } else {
            rig.spawn().await
        });
    }
    let mut online = [true; 3];
    let mut rng = Rng::new(seed);

    for _ in 0..STEPS {
        let who = rng.below(3) as usize;
        let replica = &replicas[who];
        let id = format!("r{}", rng.below(8));
        match rng.below(100) {
            // Edit: sometimes both fields, sometimes one (a field removal).
            0..=29 => {
                let mut data = json!({ "title": format!("t{}", rng.below(5)) });
                if rng.below(3) > 0 {
                    data["n"] = json!(rng.below(3));
                }
                replica.sync.put("items", id, data).await.unwrap();
            }
            // Field-level edit: set a field, take one away, or both. Often
            // aimed at a record this replica does not hold, or at a value
            // that is already there; either must leave no trace.
            30..=44 => {
                let title = json!(format!("t{}", rng.below(5)));
                let patch = match rng.below(4) {
                    0 => Patch::new().set("title", title),
                    1 => Patch::new().set("n", json!(rng.below(3))),
                    2 => Patch::new().remove("n"),
                    _ => Patch::new().set("title", title).remove("n"),
                };
                replica.sync.patch("items", id, patch).await.unwrap();
            }
            45..=54 => replica.sync.delete("items", id).await.unwrap(),
            // Outage or recovery.
            55..=69 => {
                online[who] = !online[who];
                replica.net.set_online(online[who]);
            }
            70..=87 => replica.sync.sync_now().await.unwrap(),
            // Let timers fire: debounced flushes, retries, queued events.
            88..=95 => tokio::time::sleep(Duration::from_millis(rng.below(60))).await,
            // The link changes speed. With requests that take time, the
            // steps that follow land while one is in flight: writes are
            // captured mid-push, mid-pull and mid-snapshot, and restores
            // happen between a request and its response.
            96..=97 => {
                let delay = |rng: &mut Rng| Duration::from_millis(rng.below(4) * 15);
                replica.wire.set_push_delay(delay(&mut rng));
                replica.wire.set_pull_delay(delay(&mut rng));
                replica.wire.set_snapshot_delay(delay(&mut rng));
            }
            // The workspace is restored from a backup taken right now.
            _ => {
                let (backup, _) = core.store().snapshot(WS).await.unwrap();
                core.restore(WS, backup).await.unwrap();
            }
        }
    }

    // Everyone stops editing and can reach the server.
    for replica in &replicas {
        replica.go_online();
    }
    let all: Vec<&Replica> = replicas.iter().collect();
    settle_all(&all).await;

    let context = format!("policy {policy_name}, seed {seed}");
    let (mut expected, _) = core.store().snapshot(WS).await.unwrap();
    expected.sort_by(|a, b| a.id.cmp(&b.id));
    for (i, replica) in replicas.iter().enumerate() {
        assert_eq!(
            replica.sync.status(),
            SyncStatus::Synced,
            "replica {i} ({context})"
        );
        assert!(
            replica.outbox().await.is_empty(),
            "replica {i} still has queued work ({context})"
        );
        let mut local: Vec<Record> = replica.sync.list("items").await.unwrap();
        local.sort_by(|a, b| a.id.cmp(&b.id));
        // Whole records: payload, stamp and changefeed position must match
        // the server row, not just the visible data.
        assert_eq!(local, expected, "replica {i} diverged ({context})");
    }
}

#[tokio::test(start_paused = true)]
async fn replicas_converge_under_whole_record_lww() {
    for seed in SEEDS {
        random_run("Lww", Lww::default(), false, seed).await;
    }
}

#[tokio::test(start_paused = true)]
async fn replicas_converge_when_deleted_ids_may_be_recreated() {
    for seed in SEEDS {
        random_run("Lww+resurrect", Lww { resurrect: true }, false, seed).await;
    }
}

#[tokio::test(start_paused = true)]
async fn replicas_converge_under_field_wise_merge() {
    for seed in SEEDS {
        random_run("FieldLww", FieldLww::default(), true, seed).await;
    }
}

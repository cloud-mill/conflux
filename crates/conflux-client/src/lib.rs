//! # conflux-client
//!
//! The Conflux client engine: offline-first, self-healing record sync.
//!
//! ```no_run
//! use conflux_client::{MemoryStore, SyncEngine};
//! use serde_json::json;
//!
//! # async fn demo(transport: impl conflux_core::Transport) -> Result<(), Box<dyn std::error::Error>> {
//! let sync = SyncEngine::builder()
//!     .store(MemoryStore::new())
//!     .transport(transport) // e.g. conflux_http::HttpTransport
//!     .spawn()
//!     .await?;
//!
//! sync.put("tasks", "t1", json!({ "title": "Ship it", "done": false })).await?;
//! let task = sync.get("tasks", "t1").await?;
//! # let _ = task;
//! # Ok(())
//! # }
//! ```
//!
//! Local writes are captured atomically and pushed in the background;
//! remote changes arrive through live events or polling; outages, server
//! restores, refused writes and conflicts are handled autonomously - the
//! application only ever sees status and events, never a chore.
//!
//! # The pieces
//!
//! - [`SyncEngine::builder`] wires a store, a transport and (optionally) a
//!   resolver and an [`EngineConfig`], and spawns the engine task.
//! - [`SyncHandle`] is what the application holds: `put`, `patch`,
//!   `delete`, `get`, `list`, plus status, events and the recovery log.
//! - [`Patch`] is a field-level write: the fields to set and to remove on
//!   a record that exists, for editors that hold a record open while
//!   others change it (see [`patch`]).
//! - [`MemoryStore`] is the built-in store for tests and throwaway
//!   replicas; `conflux-sqlite` provides a durable one.
//! - [`SyncStatus`] and [`SyncEvent`] are everything the engine reports.
//!
//! The engine needs a Tokio runtime. It does not need a network: the
//! design notes in [`engine`] describe what happens on every kind of
//! failure, and PROTOCOL.md in the repository root is the contract it
//! implements.
//!
//! # Living with outages
//!
//! Nothing about being offline is an error. Writes are captured, reads are
//! served, and the status says what is going on:
//!
//! ```
//! use conflux_client::{MemoryStore, SyncEngine, SyncStatus};
//! use conflux_server::{LoopbackTransport, MemoryServerStore, SyncCore};
//! use serde_json::json;
//! use std::sync::Arc;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let server = Arc::new(SyncCore::new(MemoryServerStore::new()));
//! let transport = Arc::new(LoopbackTransport::new(server.clone(), "demo"));
//! let sync = SyncEngine::builder()
//!     .store(MemoryStore::new())
//!     .transport_arc(transport.clone())
//!     .spawn()
//!     .await?;
//!
//! transport.set_online(false); // pull the plug
//! sync.put("notes", "n1", json!({ "body": "written in a tunnel" })).await?;
//! sync.sync_now().await?; // an attempt is made, fails, and that is fine
//! assert_eq!(sync.status(), SyncStatus::Offline { pending: 1 });
//! assert!(sync.get("notes", "n1").await?.is_some());
//!
//! transport.set_online(true); // back in range
//! sync.sync_now().await?;
//! assert_eq!(sync.status(), SyncStatus::Synced);
//! # sync.shutdown().await;
//! # Ok(())
//! # }
//! ```

#![warn(missing_docs)]

pub mod config;
pub mod engine;
pub mod events;
pub mod memory;
pub mod patch;

pub use config::EngineConfig;
pub use engine::{EngineError, SyncEngine, SyncEngineBuilder, SyncHandle};
pub use events::{SyncEvent, SyncStatus};
pub use memory::MemoryStore;
pub use patch::Patch;

/// Re-export of the protocol crate, so applications need only one direct
/// dependency.
pub use conflux_core as core;

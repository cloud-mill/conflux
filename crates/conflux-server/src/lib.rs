//! # conflux-server
//!
//! The reference Conflux server: transport-independent protocol logic
//! ([`SyncCore`]), a pluggable storage contract ([`ServerStore`]) with an
//! in-memory implementation, pluggable validation and merge policies, an
//! axum HTTP + SSE layer ([`http::router`]), and an in-process
//! [`loopback::LoopbackTransport`] for embedded use and tests. A durable
//! `ServerStore` over SQLite is in the `conflux-server-sqlite` crate.
//!
//! Minimal HTTP server:
//!
//! ```no_run
//! use std::sync::Arc;
//! use conflux_server::{http, MemoryServerStore, SyncCore};
//!
//! # async fn serve() -> Result<(), Box<dyn std::error::Error>> {
//! let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
//! let app = http::router(core, Arc::new(http::SingleWorkspace("demo".into())));
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:8787").await?;
//! axum::serve(listener, app).await?;
//! # Ok(())
//! # }
//! ```
//!
//! # What to implement for production
//!
//! The crate is a reference: correct, small, and by itself not durable (its
//! one store is in memory). A deployment keeps [`SyncCore`] and the HTTP
//! layer as they are and supplies the parts that are its own:
//!
//! - a durable [`ServerStore`]: `SqliteServerStore` from the
//!   `conflux-server-sqlite` crate, or an implementation over its own
//!   database (the trait's docs list what must never go backwards);
//! - an [`http::Authenticator`] that maps its tokens to workspaces;
//! - optionally a [`Validator`] and a [`MergePolicy`], when the defaults
//!   ([`BasicValidator`], whole-record [`Lww`]) are not the right fit;
//!   add [`MaxClockSkew`] when clients are not under your control;
//! - an admin path to [`SyncCore::restore`], which is intentionally not
//!   exposed over HTTP.
//!
//! `SyncCore` can also be driven directly, with no transport at all:
//!
//! ```
//! use conflux_core::types::{OpKind, OpResult, Operation, PullRequest, PushRequest};
//! use conflux_server::{MemoryServerStore, SyncCore};
//! use serde_json::json;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let core = SyncCore::new(MemoryServerStore::new());
//!
//! let op = Operation {
//!     op_id: "op-1".into(),
//!     collection: "tasks".into(),
//!     id: "t1".into(),
//!     kind: OpKind::Put,
//!     data: Some(json!({ "title": "Ship it" })),
//!     updated_at: 1_024,
//!     generation: 1,
//! };
//! let request = PushRequest { client_id: "replica-1".into(), generation: 1, ops: vec![op] };
//!
//! // Applied at the first changefeed position...
//! let response = core.push("workspace", request.clone()).await?;
//! assert_eq!(response.outcomes[0].result, OpResult::Applied { seq: 1 });
//! // ...and a retry of the same op is answered from its receipt, not re-applied.
//! let retry = core.push("workspace", request).await?;
//! assert_eq!(retry.outcomes[0].result, OpResult::Applied { seq: 1 });
//!
//! let page = core.pull("workspace", PullRequest { since: 0, limit: 100 }).await?;
//! assert_eq!((page.changes.len(), page.cursor, page.has_more), (1, 1, false));
//! # Ok(())
//! # }
//! ```

#![warn(missing_docs)]

pub mod core;
pub mod http;
pub mod loopback;
pub mod policy;
pub mod store;

pub use core::{PushError, SyncCore, WorkspaceEvent, WorkspaceEvents};
pub use loopback::LoopbackTransport;
pub use policy::{
    ArrivalOrder, BasicValidator, FieldLww, FnValidator, Lww, MaxClockSkew, MergeOutcome,
    MergePolicy, Validator,
};
pub use store::{
    ChangePage, MemoryServerStore, ServerStore, ServerStoreError, WorkspaceMeta,
    DEFAULT_RECEIPT_RETENTION,
};

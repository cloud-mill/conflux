# Conflux

**Write anywhere. Agree everywhere.**

Conflux is an offline-first sync engine for Rust. Your app reads and writes
a copy of its data on the device and never waits for the network. Conflux
works in the background to bring every device and the server to the same
state, through outages, crashes, conflicting edits and even a server
restored from backup.

There is no spinner to show, no "retry?" dialog and no merge prompt. Conflux
is built to one rule: **the user is never interrupted, never asked to resolve
anything, and never loses data silently.**

**New here?** The [Quickstart](#quickstart) has a demo of two replicas
converging, healing after an outage and replaying their work over a restored
backup.

**Contents:** [Why Conflux](#why-conflux) ·
[Features](#features) ·
[Crates](#crates) ·
[Installation](#installation) ·
[Quickstart](#quickstart) ·
[Usage](#usage) ·
[Configuration](#configuration) ·
[Architecture](#architecture) ·
[Extension points](#extension-points) ·
[Development](#development)

## Why Conflux

- **Instant.** Every read and write is local. A slow connection delays
  syncing; it never delays the app.
- **Self-healing.** Lost replies, dropped connections, crashes in the middle
  of a sync, refused writes: the engine retries, repairs and converges by
  itself. A network failure never reaches your code as an error. It shows up
  as an `Offline` status and clears when the connection does.
- **No conflicts for the user to resolve.** The server settles concurrent
  edits by a policy you choose: newest wins, merge field by field, or your
  own. Nobody is shown a merge dialog.
- **Safe to restore.** Roll the server back to a backup and every device
  follows. Work that had not been delivered is replayed, with a paper trail
  of what it replaced.
- **Yours to shape.** Storage, transport, validation, merging and
  authentication are traits. SQLite stores for the replica and for the
  server, HTTP with server-sent events and an in-process transport are
  included.

## Features

| Feature                                     | What it gives you                                                                                                                                                                                                 |
|---------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Offline-first writes**                    | A change is saved to the local replica and queued in one transaction. The app carries on, and delivery happens in the background.                                                                                 |
| **Applied once**                            | Sent batches are frozen and retried byte for byte, and the server answers repeats from receipts. A lost response never applies a change twice.                                                                    |
| **Live updates**                            | Other devices are told of a change as it happens, over server-sent events or any event stream. Events carry no data, so a missed one costs time, never correctness.                                               |
| **Cheap catch-up**                          | A device asks for what changed since its cursor and gets the latest version of each changed record. The cost follows what changed, not how much history there is.                                                 |
| **Pluggable conflict policy**               | Whole-record last-writer-wins, field-by-field merge so that concurrent edits to different fields of one record all survive, or your own `MergePolicy`.                                                            |
| **Clocks that tolerate skew**               | Edits are ordered by a hybrid logical clock: once a device has seen a change, its next edit outranks it, however wrong its wall clock. `MaxClockSkew` turns away writes stamped too far in the future.            |
| **Deletes that stay deleted**               | Tombstones win over late edits, with optional resurrection.                                                                                                                                                       |
| **Server-side validation**                  | A size cap, a collection allowlist, a clock-skew bound, or any function. A refused write never blocks the queue behind it.                                                                                        |
| **Self-repair**                             | When the server turns a change down, the replica re-reads a snapshot and shows what the server holds. No dialog.                                                                                                  |
| **Generation fencing**                      | A server-side restore raises the workspace generation. Replicas adopt it from a snapshot, rebase their queued work, archive what the replay overwrites, and replay it as ordinary edits, with nobody stepping in. |
| **A recovery log instead of error dialogs** | Work the engine refused or replayed is archived locally with its full payload (edits that lost a conflict too, if you ask), to inspect, export or redo through the API.                                           |
| **Workspaces**                              | Each user or team syncs its own data set, chosen by its bearer token. Events and locks are per workspace, so a busy one does not slow the rest.                                                                   |
| **Fractional ordering keys**                | `conflux_core::ordering` gives user-sortable lists that survive concurrent reordering.                                                                                                                            |
| **An open protocol**                        | Four JSON-over-HTTP calls, specified in [`PROTOCOL.md`](PROTOCOL.md). A client in any language can speak it.                                                                                                      |
| **A server that keeps its data**            | `conflux-server-sqlite` stores every workspace in one SQLite file, each write on disk before it is answered. Stop the server, or kill it, and replicas carry on with the cursors they hold.                       |
| **Tested the hard way**                     | Over 490 tests, including seeded random runs that mix edits, outages, slow links, restores and server restarts, then check that every replica converged.                                                          |

## Crates

| Crate                   | What it is                                                                                                                                            |
|-------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------|
| `conflux-core`          | Protocol types, traits (`LocalStore`, `Transport`, `Resolver`), HLC, field merge, ordering keys. No IO.                                               |
| `conflux-client`        | The sync engine and handle, plus an in-memory store.                                                                                                  |
| `conflux-sqlite`        | Durable `LocalStore` over SQLite.                                                                                                                     |
| `conflux-server`        | Reference server: protocol core, `ServerStore` trait + memory impl, merge/validation policies, axum HTTP + SSE router, in-process loopback transport. |
| `conflux-server-sqlite` | Durable `ServerStore` over SQLite.                                                                                                                    |
| `conflux-http`          | HTTP + SSE `Transport` matching the reference server.                                                                                                 |

`conflux-client` re-exports `conflux-core` as `conflux_client::core`, so an
application rarely needs to name the core crate itself.

## Installation

Conflux is used straight from this repository; nothing is published to
crates.io. Add the crates you need as path (or git) dependencies:

```toml
[dependencies]
conflux-client = { path = "../conflux/crates/conflux-client" }
conflux-sqlite = { path = "../conflux/crates/conflux-sqlite" }  # durable local store
conflux-http = { path = "../conflux/crates/conflux-http" }    # HTTP + SSE transport
conflux-server = { path = "../conflux/crates/conflux-server" }  # the server, or embedded mode
conflux-server-sqlite = { path = "../conflux/crates/conflux-server-sqlite" }  # durable server store

tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
serde_json = "1"
```

Requirements:

- **Rust 1.80** or newer.
- **A Tokio runtime.** The engine is a spawned task; `spawn()` must be
  called from inside one.
- **A C compiler**, for `conflux-sqlite` and `conflux-server-sqlite` only:
  SQLite is compiled from source and linked statically, so there is no
  system library to install.
- `conflux-http` uses `rustls`; OpenSSL is not needed.

## Quickstart

Server (or mount `conflux_server::http::router` inside your own axum app):

```rust
use std::sync::Arc;
use conflux_server::{http, MemoryServerStore, SyncCore};

let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
let app = http::router(core, Arc::new(http::SingleWorkspace("demo".into())));
let listener = tokio::net::TcpListener::bind("127.0.0.1:8787").await?;
axum::serve(listener, app).await?;
```

That server forgets everything when it stops. To keep the workspaces, give
the core a `conflux_server_sqlite::SqliteServerStore::open("server.db")?`
instead (see [Configuration](#server)).

Client:

```rust
use conflux_client::{SyncEngine, SyncStatus};
use conflux_sqlite::SqliteStore;
use conflux_http::HttpTransport;
use serde_json::json;

let sync = SyncEngine::builder()
    .store(SqliteStore::open("replica.db")?)
    .transport(HttpTransport::new("http://127.0.0.1:8787").bearer("dev"))
    .spawn()
    .await?;

sync.put("tasks", "t1", json!({ "title": "Ship it", "done": false })).await?;
let task = sync.get("tasks", "t1").await?;          // local, never blocks on network
let mut events = sync.events();                     // broadcast of engine events
let status = sync.status();                         // Synced / Pending / Offline / Syncing
```

Embedded (client and server in one process, no network at all):

```rust
use std::sync::Arc;
use conflux_client::{MemoryStore, SyncEngine};
use conflux_server::{LoopbackTransport, MemoryServerStore, SyncCore};

let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
let sync = SyncEngine::builder()
    .store(MemoryStore::new())
    .transport(LoopbackTransport::new(core.clone(), "workspace"))
    .spawn()
    .await?;
```

Try the full lifecycle (convergence, outage, restore with replay):

```sh
cargo run -p conflux-client --example demo
cargo run -p conflux-server --example serve
```

## Usage

Everything goes through the `SyncHandle` that `spawn()` returns. It is
cheap to clone; hand a clone to every part of the app that needs one.

### Reading and writing

```rust
sync.put("tasks", "t1", json!({ "title": "Ship it" })).await?;  // create or replace
sync.patch("tasks", "t1", Patch::new().set("done", json!(true))).await?;  // change some fields
sync.delete("tasks", "t1").await?;

let one = sync.get("tasks", "t1").await?;    // Option<Record>
let all = sync.list("tasks").await?;         // Vec<Record>, unordered
```

A write returns once it is captured in the local store, not when the server
has it. Reads come from the local replica and include queued edits. A `put`
replaces the whole payload; records are created by writing them, and
collections by naming them. A payload may nest arrays and objects up to 100
levels deep; a deeper one is rejected by the write itself.

A `patch` sets or removes the top-level fields it names on a record that
exists, and leaves every other field as the replica holds it at that
moment. It returns `false`, having written nothing, when the record is
missing or deleted, or when no field would change. Use it wherever the app
keeps a record open while other devices may edit it: a `put` of a copy read
earlier writes that copy's old values back over whatever has arrived since
(see [Conflict policies](#conflict-policies)).

### Status and events

`status()` is the current state; `watch_status()` gives a
`tokio::sync::watch` receiver for driving a sync indicator:

```rust
let mut status = sync.watch_status();
tokio::spawn(async move {
    while status.changed().await.is_ok() {
        match *status.borrow() {
            SyncStatus::Synced => println!("all changes saved"),
            SyncStatus::Pending { pending } | SyncStatus::Syncing { pending } => {
                println!("saving {pending} change(s)")
            }
            SyncStatus::Offline { pending } => println!("offline, {pending} queued"),
        }
    }
});
```

`events()` is a broadcast of what the engine did. The one most UIs need is
`Applied`, which names the records that changed underneath the app:

```rust
use conflux_client::SyncEvent;
use tokio::sync::broadcast::error::RecvError;

let mut events = sync.events();
loop {
    match events.recv().await {
        Ok(SyncEvent::Applied { keys }) => { /* re-read these records */ }
        Ok(SyncEvent::SnapshotApplied { .. }) => { /* re-read everything */ }
        Ok(SyncEvent::OpRefused { op, reason }) => { /* archived; maybe tell the user */ }
        Ok(_) => {}
        // A slow consumer skips events rather than slowing the engine.
        Err(RecvError::Lagged(_)) => { /* re-read everything */ }
        Err(RecvError::Closed) => break,
    }
}
```

### Conflict policies

The server decides how concurrent writes combine; the client only needs to
be told when a collection is merged field by field. Configure both sides to
match:

| Goal                                                         | Server (`SyncCore::with`) | Client                                                                                   |
|--------------------------------------------------------------|---------------------------|------------------------------------------------------------------------------------------|
| Newest whole record wins, deleted ids stay deleted (default) | `Lww::default()`          | nothing                                                                                  |
| Same, but a deleted id may be written again                  | `Lww { resurrect: true }` | nothing                                                                                  |
| Concurrent edits to different fields both survive            | `FieldLww::default()`     | list the collection in `EngineConfig::field_merged` and use `.resolver(FieldLwwResolve)` |
| Single writer, no arbitration                                | `ArrivalOrder`            | nothing                                                                                  |

```rust
use conflux_client::core::resolver::FieldLwwResolve;
use conflux_client::EngineConfig;
use conflux_server::{BasicValidator, FieldLww, MemoryServerStore, SyncCore};

// Server
let core = SyncCore::with(MemoryServerStore::new(), BasicValidator::default(), FieldLww::default());

// Client
let mut config = EngineConfig::default();
config.field_merged.insert("tasks".to_string());
let sync = SyncEngine::builder()
    .store(store)
    .transport(transport)
    .config(config)
    .resolver(FieldLwwResolve)
    .spawn()
    .await?;
```

Payloads of a field-merged collection must be JSON objects. The engine adds
a reserved `_f` member holding one clock per field; leave it alone when
reading and do not set it when writing.

A collection can be switched to field merging at any time. Records written
before the switch, and devices that have not made it yet, keep working: a
write without clocks counts as a whole-record write made at its own time,
so it wins the fields it is newer for and no others.

The clocks are set when a write is captured, by comparing it with the
record the replica holds at that moment: every field of a `put` that
differs counts as edited by it. That is right for a payload the app has
just made, and wrong for a copy it read a while ago. If another device's
change arrived in between, the copy's old values differ from the replica,
are stamped as the newest edits, and undo that change on every device. An
editor that holds a record open should save with `patch`, naming only what
the user changed:

```rust
use conflux_client::Patch;

// The form was opened a minute ago; the user edited the title and nothing else.
sync.patch("tasks", "t1", Patch::new().set("title", json!("Ship it today"))).await?;
```

A patch is applied inside the engine to the record as it is now, so fields
it does not name keep their values and their clocks. A record written
before its collection was field merged has no clocks yet; its untouched
fields are then dated by that version, so the first patches two devices
make to different fields both survive. On the wire a patch is an ordinary
put; the server needs nothing new.

### The recovery log

Work the server would not take, or that could not be sent to it at all, is
archived locally with its full payload, so nothing has to be shown in a
dialog at the moment it happens:

```rust
for entry in sync.recovery().await? {
    // entry.kind: Refused | Skipped | RestoreReplay
    // entry.ops: the operations exactly as they were queued
    // entry.replaced: server versions a restore replay overwrote
}
sync.clear_recovery().await?;   // once shown or exported
```

Refused ops and restore replays are always archived. Edits that merely lost
a conflict (`Skipped`) are archived only with
`EngineConfig::archive_skipped`.

### Restoring a workspace from backup

Restores are a server-side call, on purpose not exposed over HTTP:

```rust
let backup = core.snapshot("workspace").await?.records;
// ...later:
core.restore("workspace", backup).await?;
```

Connected replicas notice through the event stream, others on their next
exchange. Each adopts the restored state, replays its own unsynced work on
top, and archives whatever that replay overwrote.

### Ordering keys

For user-sortable lists, store a key from `position_between` in each record
and sort by it as a plain string. Moving an item rewrites one record:

```rust
use conflux_client::core::ordering::position_between;

let first = position_between(None, None)?;                    // into an empty list
let last = position_between(Some(&first), None)?;             // append
let middle = position_between(Some(&first), Some(&last))?;    // insert between
assert!(first < middle && middle < last);
```

### Shutting down

`sync.shutdown().await` stops the engine once the sync cycle it may be in
the middle of has finished (a request already on the wire is seen through,
not abandoned); dropping every handle does the same. Queued work stays in
the store, and an engine spawned later on the same store carries on from
there: same identity, same cursor, same clock. Run only one engine per
store at a time.

## Configuration

### Client: `EngineConfig`

| Field                | Default | Meaning                                                                                                                                                                                                                                                            |
|----------------------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `push_batch`         | 200     | Most ops sent in one push.                                                                                                                                                                                                                                         |
| `push_bytes`         | 1 MiB   | Most bytes in one push request. An op too large to fit one is never sent: it is archived in the recovery log like an op the server refused, and the queue moves on. Keep it at or below what the server accepts in a request body (2 MiB on the reference router). |
| `pull_limit`         | 500     | Most changes requested per pull page (the reference server caps this at 2000, and ends a page early at about 1 MiB).                                                                                                                                               |
| `flush_debounce`     | 25 ms   | Pause after a local write before pushing, so a burst of edits goes out as one batch.                                                                                                                                                                               |
| `retry_initial`      | 1 s     | First retry delay after a failure; doubles each time.                                                                                                                                                                                                              |
| `retry_max`          | 30 s    | Ceiling for the retry delay, and the rate used after rejected credentials.                                                                                                                                                                                         |
| `reconcile_interval` | 5 min   | Safety-net sync even when nothing prompts one. With a transport that has no live events, this is the polling rate.                                                                                                                                                 |
| `field_merged`       | empty   | Collections whose payloads carry per-field clocks (see [Conflict policies](#conflict-policies)).                                                                                                                                                                   |
| `archive_skipped`    | `false` | Also archive edits that lost a conflict.                                                                                                                                                                                                                           |

```rust
use std::time::Duration;
let config = EngineConfig {
    reconcile_interval: Duration::from_secs(30),
    archive_skipped: true,
    ..EngineConfig::default()
};
```

`push_bytes` is the one setting here that has to agree with the server. A
request larger than the server (or a proxy in front of it) accepts is
turned away whole, and the engine can only treat that as an outage, so a
budget above the limit would leave a large backlog queued for good. It is
also the largest write a replica can deliver, so it has to stay above the
largest record the server's validator admits. The `conflux_server::http`
documentation lists the limits involved and how to move them together.

The builder also takes `.resolver(...)` (how a remote change combines with
a queued local edit; default `PendingWins`) and `.clock(...)` (the wall
clock in milliseconds, replaceable for tests).

### Client: transports and stores

- `HttpTransport::new(base_url).bearer(token)`; `.client(reqwest::Client)`
  to bring your own timeouts, proxy or TLS setup. The defaults allow 10 s to
  connect and 120 s per request.
- `SqliteStore::open(path)` for a durable replica; `MemoryStore::new()` for
  tests and throwaway replicas.

### Server

- **Validation**: `BasicValidator { max_bytes, collections }` (default: any
  collection, payloads up to 512 KiB), `BasicValidator::with_collections`,
  or `FnValidator(|op| ...)` for anything else. `MaxClockSkew::new(tolerance)`
  refuses writes stamped too far ahead of the server's clock; combine
  validators by putting them in a tuple:

  ```rust
  let validator = (
      BasicValidator::with_collections(["tasks"]),
      MaxClockSkew::new(Duration::from_secs(10 * 60)),
  );
  let core = SyncCore::with(MemoryServerStore::new(), validator, Lww::default());
  ```

  Whatever the validator, timestamps outside the protocol's range (above
  `conflux_core::hlc::MAX_STAMP`) are refused.
- **Merge policy**: see [Conflict policies](#conflict-policies).
- **Authentication**: an `Authenticator` maps a bearer token to a workspace
  id. `StaticTokens` is a fixed table; `SingleWorkspace` accepts everyone
  and is for development only.
- **Storage**: `MemoryServerStore` keeps everything in process memory, for
  development, tests and embedding. `SqliteServerStore` (crate
  `conflux-server-sqlite`) keeps every workspace in one SQLite file:

  ```rust
  use conflux_server_sqlite::SqliteServerStore;

  let core = SyncCore::new(SqliteServerStore::open("server.db")?);
  ```

  A write is on disk before it is answered, so the seqs and generations
  replicas hold stay valid when the server restarts or is killed. That
  costs one `fsync` per push, however many ops it applies, and writes to
  all workspaces take turns; pulls do not wait for them. Run one server process per file, and
  never put an old copy of the file in the place of the live one: the
  crate's documentation says how to go back to a backup safely. A
  deployment with a database of its own implements `ServerStore` over it;
  the trait's documentation lists what must never go backwards.

  Every applied op leaves a receipt of about a hundred bytes. Both stores
  drop receipts older than 30 days, so what they hold is one to two months
  of writes and does not grow with the age of the server. On a busy server
  a shorter retention saves space:

  ```rust
  // Recognise the retry of a push for a week; forget older receipts.
  let week = Duration::from_secs(7 * 24 * 3600);
  let store = SqliteServerStore::open("server.db")?.with_receipt_retention(week);
  // The in-memory store takes the same setting:
  let store = MemoryServerStore::with_receipt_retention(week);
  ```

  Pick the longest outage after which a client's retry of a push it never
  got an answer to must still be recognised. A retry that comes later is
  merged again like a new op; the method's documentation says what that
  means under each merge policy. `Duration::MAX` keeps every receipt.
- **Sizing**: a write costs the same however many clients are connected to
  other workspaces. Events are delivered per workspace, and each workspace
  of the in-memory store has its own lock. The cost of a write does grow
  with its own workspace, because every other replica of that workspace
  pulls the change: give each user or team a workspace instead of sharing
  one among everybody. Every connected replica holds an event stream open,
  plus a second connection while it is active, so raise the process's
  open-file limit well above the 1,024 that many systems default to.
  Responses do not grow with the workspace: changes and snapshots both
  come in pages of about 1 MiB, so a replica that starts empty on a large
  workspace fetches it in many small requests. With the SQLite store it
  writes each page to disk as it arrives, so the memory it needs does not
  grow with the workspace either.

## Architecture

```mermaid
flowchart LR
    subgraph server["On the server"]
        direction TB
        core["SyncCore<br/>one op at a time<br/>per workspace"]
        validator["Validator<br/>may it be stored?"]
        policy["MergePolicy<br/>what does the record become?"]
        remote[("ServerStore<br/>rows by seq · receipts<br/>generation")]
        core --> validator --> policy --> remote
    end

    subgraph device["On each device"]
        direction TB
        app(["Your app"])
        engine["Sync engine<br/>one background task,<br/>the only writer"]
        local[("LocalStore<br/>records · outbox<br/>recovery log")]
        app -- "put · delete" --> engine
        engine <--> local
        local -. "get · list<br/>never waits" .-> app
    end

    device <-- "push: queued ops<br/>pull: what changed<br/>snapshot: everything" --> server
    server -. "events: something changed" .-> device
```

The two sides talk through a `Transport`: HTTP with server-sent events, or
an in-process loopback. The stores, the validator, the merge policy and the
transport are all traits; see [Extension points](#extension-points).

One background task owns all replica writes and runs a single cycle:
flush the outbox, repair from a snapshot when needed, pull the changefeed.
Live events, reconnects, local edits (debounced), retries after a failure
and a reconcile interval all just trigger the cycle. While a cycle waits on
the network the task keeps capturing local writes, so `put` and `delete`
return as soon as the store has them, however slow the server is. The full
design rationale and wire format are in [PROTOCOL.md](PROTOCOL.md).

One write, from the device that makes it to the others:

```mermaid
sequenceDiagram
    autonumber
    participant App as Your app
    participant Engine as Sync engine
    participant Server as SyncCore (server)
    participant Other as Other devices

    App->>Engine: put("tasks", "t1", data)
    Note over Engine: record and op saved locally,<br/>in one transaction
    Engine-->>App: done, without touching the network
    Note over Engine: 25 ms pause, so a burst travels together
    Engine->>Server: push the queued ops
    Note over Server: validate, merge,<br/>store at the next seq
    Server-->>Engine: one answer per op
    Server--)Other: event: something changed
    Engine->>Server: pull everything after my cursor
    Server-->>Engine: changed rows and the new cursor
    Other->>Server: pull everything after my cursor
    Server-->>Other: changed rows and the new cursor
```

The ideas the rest is built on:

- **Capture is one transaction.** A local write stores the record and
  queues its op together, so a crash never leaves one without the other.
  Edits to a record coalesce into its queued op until that op is first
  sent; from then on the op is frozen and retried byte for byte.
- **The server numbers every applied write.** Each write moves its record
  to a fresh `seq`, so "everything after my cursor" is exactly the latest
  version of what changed. Replicas apply a page and advance their cursor
  in one transaction.
- **Events carry no data.** They only say "pull now"; missing one costs
  latency, never correctness.
- **Acknowledged but not applied means repair.** When the server skips or
  refuses an op, the replica is showing something the changefeed will not
  correct, so it re-reads a snapshot.
- **Restores are fenced by a generation number.** A replica of the old
  timeline cannot write into the new one by accident; it adopts first and
  replays deliberately.

Dependencies point one way: `conflux-core` knows nothing of the others,
`conflux-client` and `conflux-server` each build on core alone, and the
transport and store crates plug in from the outside.

## Extension points

| Trait           | Side   | Implement to                                                                                                                         |
|-----------------|--------|--------------------------------------------------------------------------------------------------------------------------------------|
| `LocalStore`    | client | Persist the replica anywhere (provided: memory, SQLite).                                                                             |
| `Transport`     | client | Carry the four protocol calls over anything (provided: HTTP + SSE, in-process loopback).                                             |
| `Resolver`      | client | Decide how remote puts combine with queued local edits (provided: pending-wins, field-LWW merge).                                    |
| `ServerStore`   | server | Persist workspaces in your database (provided: memory, SQLite).                                                                      |
| `MergePolicy`   | server | Decide how concurrent writes combine (provided: arrival order, LWW, field LWW).                                                      |
| `Validator`     | server | Refuse what must never be stored (provided: size cap + collection allowlist, a clock-skew bound, any function, and tuples of these). |
| `Authenticator` | server | Map bearer tokens to workspaces (provided: static tokens, single workspace).                                                         |

A new `LocalStore` can be checked against the same contract suite the
built-in stores pass: see `crates/conflux-sqlite/tests/contract.rs`. A new
`ServerStore` has one of its own:
`crates/conflux-server-sqlite/tests/contract.rs`.

Two of these traits have methods with default implementations that a
durable implementation should override, because the default gives up a
guarantee in exchange for compiling without changes:

- `LocalStore::max_stamp`, `repair_pending` and `set_repair_pending` carry
  the replica's clock and a pending self-repair across restarts.
- `ServerStore::apply_with_receipt` stores a record and the receipt of the
  op that wrote it; make it one transaction.
- `ServerStore::apply_batch` stores everything one push applies; make it
  one transaction too, and a push costs one commit instead of one per op.

## Development

```sh
cargo test --workspace                    # unit, integration, doc and HTTP tests
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```

Nothing needs to be running: every test brings up what it needs in-process.
The HTTP tests bind ephemeral ports on `127.0.0.1` and make no outside
connections.

### Where the tests are

| Location                                         | Covers                                                                                                                                                                                                                                                        |
|--------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `crates/*/src/**` (`#[cfg(test)]`, doc examples) | Pure logic next to its code: HLC, field merge, ordering keys, wire formats, server policies, the in-memory server store.                                                                                                                                      |
| `conflux-client/tests/`                          | The engine against a real in-process server: `engine` (end-to-end scenarios), `outbox`, `conflicts`, `catch_up`, `restore`, `faults`, `convergence` (seeded random interleavings).                                                                            |
| `conflux-server/tests/`                          | `core` (the protocol's server half, including concurrency and store failures), `loopback`, `http` (wire format, status codes, a full client/server run).                                                                                                      |
| `conflux-http/tests/`                            | The HTTP transport against a scripted local server: every status and failure mode, reconnecting event stream.                                                                                                                                                 |
| `conflux-sqlite/tests/`                          | `contract` (one suite run against every `LocalStore`), `store` (durability, rollback, corrupt files, concurrency).                                                                                                                                            |
| `conflux-server-sqlite/tests/`                   | `contract` (one suite run against every `ServerStore`), `store` (durability across reopening and across a kill, rollback, damaged files, concurrency, receipt retention), `engine` (real engines through server restarts and kills, with seeded random runs). |

### Conventions

- **Time is simulated.** Engine tests run under
  `#[tokio::test(start_paused = true)]`, so debounce, backoff and reconcile
  timers fire instantly and in a fixed order. Tests wait for conditions
  (`wait_until!`, `settle`), never for wall-clock durations. The exceptions
  are tests over real sockets, which cannot use a paused clock.
- **Shared fixtures** for engine tests are in
  `conflux-client/tests/common/mod.rs`: a `Rig` builder for replicas, a
  `Wire` that records and can break each kind of request, and a store whose
  writes can be made to fail.
- **Known defects are tests.** A confirmed bug that is not fixed on the
  spot gets a test that asserts the correct behavior, marked
  `#[ignore = "known defect: ..."]`. Fixing it means deleting the
  attribute. There are none at the moment, so
  `cargo test --workspace -- --ignored` runs nothing.
- **Public items are documented.** Every crate enables
  `#![warn(missing_docs)]`, and the documentation build above must be clean.

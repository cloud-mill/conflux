//! `LoopbackTransport`: the in-process transport and its failure injection.
//!
//! The engine suites in `conflux-client` lean on this transport to simulate
//! outages, so its own behavior is pinned here, without an engine in the
//! way.

use conflux_core::transport::{Transport, TransportError};
use conflux_core::types::{OpKind, OpResult, Operation, PullRequest, PushRequest, RemoteEvent};
use conflux_server::{LoopbackTransport, MemoryServerStore, ServerStore, SyncCore};
use futures_util::StreamExt;
use serde_json::json;
use std::sync::Arc;

const WS: &str = "ws";
type Core = SyncCore<MemoryServerStore>;

fn setup() -> (Arc<Core>, LoopbackTransport<MemoryServerStore>) {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let transport = LoopbackTransport::new(core.clone(), WS);
    (core, transport)
}

fn push_of(op_id: &str, generation: u64) -> PushRequest {
    PushRequest {
        client_id: "c1".into(),
        generation,
        ops: vec![Operation {
            op_id: op_id.into(),
            collection: "tasks".into(),
            id: "t1".into(),
            kind: OpKind::Put,
            data: Some(json!({ "from": op_id })),
            updated_at: 10,
            generation,
        }],
    }
}

fn is_unavailable<T: std::fmt::Debug>(result: &Result<T, TransportError>) -> bool {
    matches!(result, Err(TransportError::Unavailable(_)))
}

#[tokio::test]
async fn calls_go_straight_to_the_core() {
    let (core, transport) = setup();

    let pushed = transport.push(push_of("op-1", 1)).await.unwrap();
    assert_eq!(pushed.outcomes[0].result, OpResult::Applied { seq: 1 });
    assert!(core.store().get(WS, "tasks", "t1").await.unwrap().is_some());

    let page = transport
        .pull(PullRequest {
            since: 0,
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!((page.changes.len(), page.cursor), (1, 1));

    let snapshot = transport.snapshot().await.unwrap();
    assert_eq!((snapshot.records.len(), snapshot.generation), (1, 1));
}

#[tokio::test]
async fn while_offline_every_call_fails_and_nothing_reaches_the_server() {
    let (core, transport) = setup();
    transport.set_online(false);

    assert!(is_unavailable(&transport.push(push_of("op-1", 1)).await));
    assert!(is_unavailable(
        &transport
            .pull(PullRequest {
                since: 0,
                limit: 10
            })
            .await
    ));
    assert!(is_unavailable(&transport.snapshot().await));
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 0);

    transport.set_online(true);
    assert!(transport.push(push_of("op-1", 1)).await.is_ok());
}

#[tokio::test]
async fn an_outage_set_before_anyone_listens_still_takes_effect() {
    // Regression: `set_online` used to be a silent no-op until the first
    // `events()` subscription existed, so a test that went offline before
    // spawning its engine was in fact online.
    let (_core, transport) = setup();
    transport.set_online(false);
    assert!(is_unavailable(&transport.snapshot().await));
}

#[tokio::test]
async fn a_stale_push_surfaces_the_servers_generation() {
    let (core, transport) = setup();
    core.restore(WS, vec![]).await.unwrap();
    assert!(matches!(
        transport.push(push_of("op-1", 1)).await,
        Err(TransportError::StaleGeneration {
            server_generation: 2
        })
    ));
}

#[tokio::test]
async fn a_dropped_response_loses_the_answer_but_not_the_write() {
    let (core, transport) = setup();
    transport.drop_next_push_response();

    assert!(is_unavailable(&transport.push(push_of("op-1", 1)).await));
    // The server did apply it; only the reply went missing.
    assert_eq!(core.store().op_receipt(WS, "op-1").await.unwrap(), Some(1));

    // One-shot: the retry gets through, and is answered from the receipt.
    let retry = transport.push(push_of("op-1", 1)).await.unwrap();
    assert_eq!(retry.outcomes[0].result, OpResult::Applied { seq: 1 });
}

#[tokio::test]
async fn a_push_that_never_reached_the_server_does_not_use_up_the_dropped_response() {
    let (core, transport) = setup();
    core.restore(WS, vec![]).await.unwrap();
    transport.drop_next_push_response();

    // Fenced, then offline: neither was a response to lose.
    assert!(matches!(
        transport.push(push_of("op-1", 1)).await,
        Err(TransportError::StaleGeneration { .. })
    ));
    transport.set_online(false);
    assert!(is_unavailable(&transport.push(push_of("op-1", 2)).await));
    transport.set_online(true);

    // The first push that is actually processed is the one that is lost.
    assert!(is_unavailable(&transport.push(push_of("op-1", 2)).await));
    assert_eq!(core.store().op_receipt(WS, "op-1").await.unwrap(), Some(1));
    assert!(transport.push(push_of("op-1", 2)).await.is_ok());
}

#[tokio::test]
async fn the_event_stream_opens_with_connected_then_relays_the_workspace() {
    let (core, transport) = setup();
    let mut events = transport.events().await;
    assert_eq!(events.next().await, Some(RemoteEvent::Connected));

    transport.push(push_of("op-1", 1)).await.unwrap();
    assert_eq!(events.next().await, Some(RemoteEvent::Changed { seq: 1 }));

    // Other workspaces on the same core are not this replica's business.
    core.restore("elsewhere", vec![]).await.unwrap();
    core.restore(WS, vec![]).await.unwrap();
    assert_eq!(
        events.next().await,
        Some(RemoteEvent::GenerationChanged { generation: 2 })
    );
}

#[tokio::test]
async fn a_stream_opened_offline_stays_silent_until_the_link_returns() {
    let (core, transport) = setup();
    transport.set_online(false);
    let mut events = transport.events().await;

    // Happens during the outage: dropped, not queued for later.
    core.restore(WS, vec![]).await.unwrap();
    // Give the forwarding task every chance to (wrongly) deliver it.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }

    transport.set_online(true);
    assert_eq!(
        events.next().await,
        Some(RemoteEvent::Connected),
        "the first thing heard after an outage is the reconnect"
    );
}

#[tokio::test]
async fn every_recovery_announces_itself() {
    let (_core, transport) = setup();
    let mut events = transport.events().await;
    assert_eq!(events.next().await, Some(RemoteEvent::Connected));

    for _ in 0..3 {
        transport.set_online(false);
        tokio::task::yield_now().await;
        transport.set_online(true);
        assert_eq!(events.next().await, Some(RemoteEvent::Connected));
    }
}

#[tokio::test]
async fn the_event_stream_ends_when_the_transport_is_dropped() {
    let (_core, transport) = setup();
    let mut events = transport.events().await;
    assert_eq!(events.next().await, Some(RemoteEvent::Connected));
    drop(transport);
    assert_eq!(events.next().await, None);
}

#[tokio::test]
async fn two_transports_on_one_core_fail_independently() {
    let (core, a) = setup();
    let b = LoopbackTransport::new(core.clone(), WS);
    a.set_online(false);

    assert!(is_unavailable(&a.snapshot().await));
    b.push(push_of("op-1", 1)).await.unwrap();
    a.set_online(true);
    assert_eq!(a.snapshot().await.unwrap().records.len(), 1);
}

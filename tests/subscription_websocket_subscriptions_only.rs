use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use async_graphql::{
    http::{WebSocket, WebSocketProtocols},
    *,
};
use futures_channel::mpsc;
use futures_util::{stream, Stream, StreamExt};
use serde_json::json;

struct Query;

#[Object]
impl Query {
    async fn value(&self, ctx: &Context<'_>) -> i32 {
        ctx.data_unchecked::<Arc<AtomicUsize>>()
            .fetch_add(1, Ordering::SeqCst);
        10
    }
}

struct Mutation;

#[Object]
impl Mutation {
    async fn value(&self, ctx: &Context<'_>) -> i32 {
        ctx.data_unchecked::<Arc<AtomicUsize>>()
            .fetch_add(1, Ordering::SeqCst);
        20
    }
}

struct Subscription;

#[Subscription]
impl Subscription {
    async fn values(&self) -> impl Stream<Item = i32> {
        stream::iter([30])
    }
}

#[tokio::test]
async fn subscriptions_only() {
    for protocol in [
        WebSocketProtocols::GraphQLWS,
        WebSocketProtocols::SubscriptionsTransportWS,
    ] {
        // None exercises the default; false also verifies the toggle can be
        // disabled.
        for enabled in [None, Some(false), Some(true)] {
            let executions = Arc::new(AtomicUsize::new(0));
            let schema = Schema::build(Query, Mutation, Subscription)
                .data(executions.clone())
                .finish();
            let (tx, rx) = mpsc::unbounded::<String>();
            let mut websocket = WebSocket::new(schema.clone(), rx, protocol);
            if let Some(enabled) = enabled {
                websocket = websocket
                    .subscriptions_only(true)
                    .subscriptions_only(enabled);
            }
            let mut websocket = websocket
                .on_connection_init(|_| async { Ok(Data::default()) })
                .on_ping(|_, _| async { Ok(None) });

            tx.unbounded_send(json!({"type": "connection_init"}).to_string())
                .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(
                    &websocket.next().await.unwrap().unwrap_text()
                )
                .unwrap(),
                json!({"type": "connection_ack"})
            );

            let next_type = match protocol {
                WebSocketProtocols::GraphQLWS => "next",
                WebSocketProtocols::SubscriptionsTransportWS => "data",
            };
            let document = "query Q { value } mutation M { value } subscription S { values }";
            for (query, operation_name, expected_data) in [
                ("{ value }", None, json!({"value": 10})),
                ("mutation { value }", None, json!({"value": 20})),
                (document, Some("Q"), json!({"value": 10})),
                (document, Some("M"), json!({"value": 20})),
                (document, Some("S"), json!({"values": 30})),
                ("subscription { values }", None, json!({"values": 30})),
            ] {
                tx.unbounded_send(
                    json!({
                        "type": "start",
                        "id": "1",
                        "payload": {"query": query, "operationName": operation_name}
                    })
                    .to_string(),
                )
                .unwrap();
                let response: serde_json::Value =
                    serde_json::from_str(&websocket.next().await.unwrap().unwrap_text()).unwrap();
                assert_eq!(response["type"], next_type);
                assert_eq!(response["id"], "1");
                if enabled == Some(true) && expected_data.get("value").is_some() {
                    assert_eq!(
                        response["payload"]["errors"][0]["message"],
                        "Only subscriptions are supported on this transport."
                    );
                    assert!(response["payload"]["data"].is_null());
                } else {
                    assert_eq!(response["payload"], json!({"data": expected_data}));
                }
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(
                        &websocket.next().await.unwrap().unwrap_text()
                    )
                    .unwrap(),
                    json!({"type": "complete", "id": "1"})
                );
            }
            assert_eq!(
                executions.load(Ordering::SeqCst),
                if enabled == Some(true) { 0 } else { 4 }
            );

            // A connection-local restriction must not affect HTTP execution.
            assert_eq!(
                schema
                    .execute("{ value }")
                    .await
                    .into_result()
                    .unwrap()
                    .data,
                value!({"value": 10})
            );
        }
    }
}

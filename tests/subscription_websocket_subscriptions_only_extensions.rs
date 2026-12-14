use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use async_graphql::{
    extensions::{Extension, ExtensionContext, ExtensionFactory, NextPrepareRequest},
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

struct Subscription;

#[Subscription]
impl Subscription {
    async fn values(&self) -> impl Stream<Item = i32> {
        stream::iter([30])
    }
}

struct RestorePersistedRequest;

impl ExtensionFactory for RestorePersistedRequest {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(RestorePersistedRequest)
    }
}

#[async_trait::async_trait]
impl Extension for RestorePersistedRequest {
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        assert!(request.query.is_empty());
        // Restoring into a fresh request must not discard the transport
        // restriction.
        let restored = Request::new("query Q { value } subscription S { values }")
            .operation_name(request.operation_name.unwrap());
        next.run(ctx, restored).await
    }
}

async fn assert_subscriptions_only(
    schema: impl Executor,
    protocol: WebSocketProtocols,
    document: &str,
    operation_names: &[&str],
) {
    let (tx, rx) = mpsc::unbounded::<String>();
    let mut websocket = WebSocket::new(schema, rx, protocol).subscriptions_only(true);
    tx.unbounded_send(json!({"type": "connection_init"}).to_string())
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&websocket.next().await.unwrap().unwrap_text())
            .unwrap(),
        json!({"type": "connection_ack"})
    );

    let (start_type, next_type) = match protocol {
        WebSocketProtocols::GraphQLWS => ("subscribe", "next"),
        WebSocketProtocols::SubscriptionsTransportWS => ("start", "data"),
    };
    for operation_name in operation_names {
        tx.unbounded_send(
            json!({
                "type": start_type,
                "id": "1",
                "payload": {"query": document, "operationName": operation_name}
            })
            .to_string(),
        )
        .unwrap();
        let response: serde_json::Value =
            serde_json::from_str(&websocket.next().await.unwrap().unwrap_text()).unwrap();
        assert_eq!(response["type"], next_type);
        assert_eq!(response["id"], "1");
        if *operation_name == "S" {
            assert_eq!(response["payload"], json!({"data": {"values": 30}}));
        } else {
            assert_eq!(response["payload"]["errors"].as_array().unwrap().len(), 1);
            assert_eq!(
                response["payload"]["errors"][0]["message"],
                "Only subscriptions are supported on this transport."
            );
            assert!(response["payload"]["data"].is_null());
        }
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                &websocket.next().await.unwrap().unwrap_text()
            )
            .unwrap(),
            json!({"type": "complete", "id": "1"})
        );
    }
}

#[tokio::test]
async fn subscriptions_only_survives_request_replacement() {
    for protocol in [
        WebSocketProtocols::GraphQLWS,
        WebSocketProtocols::SubscriptionsTransportWS,
    ] {
        let executions = Arc::new(AtomicUsize::new(0));
        let schema = Schema::build(Query, EmptyMutation, Subscription)
            .data(executions.clone())
            .extension(RestorePersistedRequest)
            .finish();

        assert_subscriptions_only(schema, protocol, "", &["Q", "S"]).await;
        assert_eq!(executions.load(Ordering::SeqCst), 0);
    }
}

#[cfg(feature = "dynamic-schema")]
#[tokio::test]
async fn dynamic_schema_subscriptions_only() {
    use async_graphql::dynamic::{
        Field, FieldFuture, Object, Schema, Subscription, SubscriptionField,
        SubscriptionFieldFuture, TypeRef,
    };

    for protocol in [
        WebSocketProtocols::GraphQLWS,
        WebSocketProtocols::SubscriptionsTransportWS,
    ] {
        let executions = Arc::new(AtomicUsize::new(0));
        let query = Object::new("Query").field(Field::new(
            "value",
            TypeRef::named_nn(TypeRef::INT),
            |ctx| {
                ctx.data_unchecked::<Arc<AtomicUsize>>()
                    .fetch_add(1, Ordering::SeqCst);
                FieldFuture::new(async { Ok(Some(Value::from(10))) })
            },
        ));
        let mutation = Object::new("Mutation").field(Field::new(
            "value",
            TypeRef::named_nn(TypeRef::INT),
            |ctx| {
                ctx.data_unchecked::<Arc<AtomicUsize>>()
                    .fetch_add(1, Ordering::SeqCst);
                FieldFuture::new(async { Ok(Some(Value::from(20))) })
            },
        ));
        let subscription = Subscription::new("Subscription").field(SubscriptionField::new(
            "values",
            TypeRef::named_nn(TypeRef::INT),
            |_| SubscriptionFieldFuture::new(async { Ok(stream::iter([Ok(Value::from(30))])) }),
        ));
        let schema = Schema::build("Query", Some("Mutation"), Some("Subscription"))
            .register(query)
            .register(mutation)
            .register(subscription)
            .data(executions.clone())
            .finish()
            .unwrap();

        assert_subscriptions_only(
            schema,
            protocol,
            "query Q { value } mutation M { value } subscription S { values }",
            &["Q", "M", "S"],
        )
        .await;
        assert_eq!(executions.load(Ordering::SeqCst), 0);
    }
}

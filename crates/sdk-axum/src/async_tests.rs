use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{Path, State},
    http::{
        Request, StatusCode,
        header::{AUTHORIZATION, CONTENT_TYPE, LOCATION},
    },
    response::{IntoResponse, Response},
    routing::post,
};
use dataplane_sdk::{
    core::{
        db::{
            control_plane::{ControlPlaneRepo, memory::MemoryControlPlaneRepo},
            data_flow::{DataFlowRepo, memory::MemoryDataFlowRepo},
            memory::{MemoryContext, MemoryTransaction},
        },
        error::HandlerResult,
        handler::DataFlowHandler,
        model::{
            control_plane::ControlPlane,
            data_address::DataAddress,
            data_flow::{DataFlow, DataFlowState},
            messages::DataFlowStatusMessage,
            participant::ParticipantContext,
        },
        notification::{InterceptorError, NotificationContext, NotificationInterceptor},
    },
    sdk::DataPlaneSdk,
};
use http_body_util::BodyExt;
use tower::ServiceExt;

use crate::router::participants_router;

struct AsyncHandler;

#[async_trait]
impl DataFlowHandler for AsyncHandler {
    type Transaction = MemoryTransaction;

    async fn can_handle(&self, _flow: &DataFlow) -> HandlerResult<bool> {
        Ok(true)
    }

    async fn on_start(
        &self,
        _tx: &mut Self::Transaction,
        flow: &DataFlow,
    ) -> HandlerResult<DataFlowStatusMessage> {
        Ok(status(flow, DataFlowState::Starting))
    }

    async fn on_prepare(
        &self,
        _tx: &mut Self::Transaction,
        flow: &DataFlow,
    ) -> HandlerResult<DataFlowStatusMessage> {
        Ok(status(flow, DataFlowState::Preparing))
    }

    async fn on_terminate(
        &self,
        _tx: &mut Self::Transaction,
        _flow: &DataFlow,
    ) -> HandlerResult<()> {
        Ok(())
    }

    async fn on_started(&self, _tx: &mut Self::Transaction, _flow: &DataFlow) -> HandlerResult<()> {
        Ok(())
    }

    async fn on_suspend(&self, _tx: &mut Self::Transaction, _flow: &DataFlow) -> HandlerResult<()> {
        Ok(())
    }
}

fn status(flow: &DataFlow, state: DataFlowState) -> DataFlowStatusMessage {
    DataFlowStatusMessage::builder()
        .data_flow_id(flow.id.clone())
        .state(state)
        .build()
}

fn data_address() -> DataAddress {
    DataAddress::builder()
        .endpoint("https://data.example.com/flow")
        .endpoint_type("https://w3id.org/dspace-sig/profile/http-pull")
        .build()
}

struct BearerInterceptor;

#[async_trait]
impl NotificationInterceptor for BearerInterceptor {
    async fn intercept(
        &self,
        _ctx: NotificationContext<'_>,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, InterceptorError> {
        Ok(request.header(AUTHORIZATION, "Bearer interceptor-token"))
    }
}

#[derive(Clone, Debug)]
struct ReceivedCallback {
    path: String,
    body: serde_json::Value,
    authorization: Option<String>,
    persisted_state: DataFlowState,
}

#[derive(Clone)]
struct CallbackState {
    received: Arc<Mutex<Vec<ReceivedCallback>>>,
    repo: MemoryDataFlowRepo,
}

async fn receive_callback(
    State(state): State<CallbackState>,
    Path((flow_id, operation)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let mut tx = MemoryTransaction;
    let persisted_state = state
        .repo
        .fetch_by_id(&mut tx, "participant-1", &flow_id)
        .await
        .expect("fetch persisted flow")
        .expect("flow persisted before callback")
        .state;
    let authorization = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    state
        .received
        .lock()
        .expect("lock callbacks")
        .push(ReceivedCallback {
            path: format!("/transfers/{flow_id}/dataflow/{operation}"),
            body,
            authorization,
            persisted_state,
        });
    StatusCode::OK.into_response()
}

async fn assert_explicit_notification(
    operation: &str,
    initial: DataFlowState,
    final_state: DataFlowState,
) {
    let repo = MemoryDataFlowRepo::default();
    let control_plane_repo = MemoryControlPlaneRepo::default();
    let received = Arc::new(Mutex::new(Vec::new()));
    let callback_state = CallbackState {
        received: Arc::clone(&received),
        repo: repo.clone(),
    };
    let callback_app = Router::new()
        .route(
            "/transfers/{flow_id}/dataflow/{operation}",
            post(receive_callback),
        )
        .with_state(callback_state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind callback server");
    let callback_url = format!(
        "http://{}",
        listener.local_addr().expect("callback address")
    );
    tokio::spawn(async move {
        axum::serve(listener, callback_app)
            .await
            .expect("serve callbacks");
    });

    let control_plane = ControlPlane::builder().id("cp-1").url(callback_url).build();
    let mut tx = MemoryTransaction;
    control_plane_repo
        .create(&mut tx, &control_plane)
        .await
        .expect("seed control plane");

    let sdk = DataPlaneSdk::builder(MemoryContext)
        .with_repo(repo.clone())
        .with_control_plane_repo(control_plane_repo)
        .with_handler(AsyncHandler)
        .with_notification_interceptor(BearerInterceptor)
        .build()
        .expect("build sdk");
    let participant = ParticipantContext::builder().id("participant-1").build();
    let app = participants_router()
        .with_state(sdk.clone())
        .layer(Extension(participant))
        .layer(Extension(control_plane));
    let message = serde_json::json!({
        "messageId": "message-1",
        "participantId": "participant-1",
        "counterPartyId": "counter-party-1",
        "dataspaceContext": "dataspace-1",
        "dataFlowId": "flow-1",
        "agreementId": "agreement-1",
        "datasetId": "dataset-1",
        "profile": "https://w3id.org/dspace-sig/profile/http-pull"
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/participant-1/dataflows/{operation}"))
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(message.to_string()))
                .expect("build request"),
        )
        .await
        .expect("call signaling endpoint");

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(
        response.headers().get(LOCATION).expect("location"),
        "/api/v1/participant-1/dataflows/flow-1/status"
    );
    let body = response
        .into_body()
        .collect()
        .await
        .expect("response body")
        .to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&body).expect("decode response");
    assert_eq!(
        body["state"],
        serde_json::to_value(&initial).expect("encode state")
    );
    assert!(body["dataAddress"].is_null());

    tokio::time::sleep(std::time::Duration::from_millis(750)).await;
    assert!(received.lock().expect("lock callbacks").is_empty());
    let mut tx = MemoryTransaction;
    let flow = repo
        .fetch_by_id(&mut tx, "participant-1", "flow-1")
        .await
        .expect("fetch transitional flow")
        .expect("transitional flow");
    assert_eq!(flow.state, initial);

    let notification = match operation {
        "start" => {
            sdk.notify_started("participant-1", "flow-1", Some(data_address()))
                .await
        }
        "prepare" => {
            sdk.notify_prepared("participant-1", "flow-1", Some(data_address()))
                .await
        }
        _ => panic!("unknown operation"),
    };
    notification.expect("explicit notification succeeds");

    let callbacks = received.lock().expect("lock callbacks").clone();
    assert_eq!(callbacks.len(), 1);
    let callback = &callbacks[0];
    let expected_operation = if operation == "start" {
        "started"
    } else {
        "prepared"
    };
    assert_eq!(
        callback.path,
        format!("/transfers/flow-1/dataflow/{expected_operation}")
    );
    assert_eq!(
        callback.authorization.as_deref(),
        Some("Bearer interceptor-token")
    );
    assert_eq!(callback.persisted_state, initial);
    assert_eq!(
        callback.body["state"],
        serde_json::to_value(&final_state).expect("encode state")
    );
    assert_eq!(
        callback.body["dataAddress"]["endpoint"],
        "https://data.example.com/flow"
    );

    let mut tx = MemoryTransaction;
    let flow = repo
        .fetch_by_id(&mut tx, "participant-1", "flow-1")
        .await
        .expect("fetch final flow")
        .expect("final flow");
    assert_eq!(flow.state, final_state);
    assert_eq!(
        flow.data_address.expect("stored data address").endpoint,
        "https://data.example.com/flow"
    );
}

#[tokio::test]
async fn starting_waits_for_an_explicit_started_notification() {
    assert_explicit_notification("start", DataFlowState::Starting, DataFlowState::Started).await;
}

#[tokio::test]
async fn preparing_waits_for_an_explicit_prepared_notification() {
    assert_explicit_notification("prepare", DataFlowState::Preparing, DataFlowState::Prepared)
        .await;
}

#[test]
fn status_location_percent_encodes_the_flow_id() {
    let uri = axum::http::Uri::from_static("/api/v1/participant/dataflows/start");
    let Ok(location) = crate::api::status_location(&uri, "flow/../other?query#fragment") else {
        panic!("status location should be valid");
    };
    assert_eq!(
        location,
        "/api/v1/participant/dataflows/flow%2F..%2Fother%3Fquery%23fragment/status"
    );
}

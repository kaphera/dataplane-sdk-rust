//  Copyright (c) 2026 Metaform Systems, Inc
//
//  This program and the accompanying materials are made available under the
//  terms of the Apache License, Version 2.0 which is available at
//  https://www.apache.org/licenses/LICENSE-2.0
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Contributors:
//         Metaform Systems, Inc. - initial API and implementation
//

use axum::{
    Extension, Json,
    extract::{OriginalUri, Path, State},
    http::{HeaderValue, StatusCode, header::LOCATION},
    response::{IntoResponse, Response},
};
use dataplane_sdk::{
    core::{
        db::tx::TransactionalContext,
        model::{
            control_plane::ControlPlane,
            data_flow::DataFlowState,
            messages::{
                DataFlowPrepareMessage, DataFlowResumeMessage, DataFlowStartMessage,
                DataFlowStartedNotificationMessage, DataFlowStatusMessage,
                DataFlowStatusResponseMessage, DataFlowSuspendMessage, DataFlowTerminateMessage,
            },
            participant::ParticipantContext,
        },
    },
    sdk::DataPlaneSdk,
};
use serde::Deserialize;

use crate::error::{SignalingError, SignalingResult};

pub(crate) fn status_location(
    uri: &axum::http::Uri,
    flow_id: &str,
) -> SignalingResult<HeaderValue> {
    let path = uri.path();
    let base = path
        .strip_suffix("/start")
        .or_else(|| path.strip_suffix("/prepare"))
        .ok_or_else(|| SignalingError::Generic(anyhow::anyhow!("unexpected signaling path")))?;
    let mut url = reqwest::Url::parse("http://localhost")
        .map_err(|error| SignalingError::Generic(anyhow::Error::new(error)))?;
    url.path_segments_mut()
        .map_err(|_| SignalingError::Generic(anyhow::anyhow!("invalid status URL base")))?
        .push(flow_id);
    let flow_id = url.path().trim_start_matches('/');
    let location = format!("{base}/{flow_id}/status");
    HeaderValue::from_str(&location)
        .map_err(|error| SignalingError::Generic(anyhow::Error::new(error)))
}

fn accepted_response(
    uri: &axum::http::Uri,
    response: &DataFlowStatusMessage,
) -> SignalingResult<Response> {
    let mut result = (StatusCode::ACCEPTED, Json(response.clone())).into_response();
    result
        .headers_mut()
        .insert(LOCATION, status_location(uri, &response.data_flow_id)?);
    Ok(result)
}

pub async fn start_flow<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Extension(control_plane): Extension<ControlPlane>,
    OriginalUri(uri): OriginalUri,
    Json(msg): Json<DataFlowStartMessage>,
) -> SignalingResult<Response>
where
    C: TransactionalContext,
{
    let response = sdk.start(&participant.id, &control_plane.id, msg).await?;
    if response.state == DataFlowState::Starting {
        accepted_response(&uri, &response)
    } else {
        Ok((StatusCode::OK, Json(response)).into_response())
    }
}

pub async fn prepare_flow<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Extension(control_plane): Extension<ControlPlane>,
    OriginalUri(uri): OriginalUri,
    Json(msg): Json<DataFlowPrepareMessage>,
) -> SignalingResult<Response>
where
    C: TransactionalContext,
{
    let response = sdk.prepare(&participant.id, &control_plane.id, msg).await?;
    if response.state == DataFlowState::Preparing {
        accepted_response(&uri, &response)
    } else {
        Ok((StatusCode::OK, Json(response)).into_response())
    }
}

#[derive(Deserialize)]
pub struct FlowParams {
    #[allow(dead_code)]
    participant_context_id: Option<String>,
    id: String,
}
pub async fn started_flow<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Path(params): Path<FlowParams>,
    Json(msg): Json<DataFlowStartedNotificationMessage>,
) -> SignalingResult<()>
where
    C: TransactionalContext,
{
    sdk.started(&participant.id, &params.id, msg).await?;
    Ok(())
}

pub async fn completed_flow<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Path(params): Path<FlowParams>,
) -> SignalingResult<()>
where
    C: TransactionalContext,
{
    sdk.completed(&participant.id, &params.id).await?;
    Ok(())
}

pub async fn flow_status<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Path(params): Path<FlowParams>,
) -> SignalingResult<Json<DataFlowStatusResponseMessage>>
where
    C: TransactionalContext,
{
    sdk.status(&participant.id, &params.id)
        .await
        .map(|status| Ok(Json(status)))?
}

pub async fn terminate_flow<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Path(params): Path<FlowParams>,
    Json(msg): Json<DataFlowTerminateMessage>,
) -> SignalingResult<()>
where
    C: TransactionalContext,
{
    sdk.terminate(&participant.id, &params.id, msg.reason)
        .await?;
    Ok(())
}

pub async fn suspend_flow<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Path(params): Path<FlowParams>,
    Json(msg): Json<DataFlowSuspendMessage>,
) -> SignalingResult<()>
where
    C: TransactionalContext,
{
    sdk.suspend(&participant.id, &params.id, msg.reason).await?;
    Ok(())
}

pub async fn resume_flow<C>(
    State(sdk): State<DataPlaneSdk<C>>,
    Extension(participant): Extension<ParticipantContext>,
    Path(params): Path<FlowParams>,
    Json(msg): Json<DataFlowResumeMessage>,
) -> SignalingResult<Json<DataFlowStatusMessage>>
where
    C: TransactionalContext,
{
    sdk.resume(&participant.id, &params.id, msg)
        .await
        .map(|status| Ok(Json(status)))?
}
